from argparse import ArgumentParser
import base64
import json
import os
import secrets
from subprocess import run
from time import sleep
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

S3_ENDPOINT = "https://s3.seaweedfs.adm.adaltas.cloud"
POLARIS_URL = os.environ.get("POLARIS_URI", "http://beer-polaris:8181").rstrip("/")
POLARIS_HTTP = build_opener(ProxyHandler({}))
REALM = "POLARIS"
PRINCIPAL = "beer_engineer"
PRINCIPAL_ROLE = "beer_data_engineering"
CATALOG_ROLE = "beer_catalog_writer"


def secret_key(namespace, name, key):
    value = run(
        [
            "kubectl", "-n", namespace, "get", "secret", name, "--ignore-not-found",
            "-o", f"jsonpath={{.data.{key}}}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    return base64.b64decode(value).decode("utf-8") if value else None


def write_secret(namespace, name, fields, update=False):
    data = {
        key: base64.b64encode(value.encode("utf-8")).decode("ascii")
        for key, value in fields.items()
    }
    resource = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name}, "data": data}
    command = ["apply", "--server-side"] if update else ["create"]
    run(["kubectl", "-n", namespace, *command, "-f", "-"], input=json.dumps(resource), text=True, check=True)


def provision_secrets(namespace):
    if secret_key(namespace, "beer-polaris-db", "password") is None:
        write_secret(namespace, "beer-polaris-db", {
            "username": "polaris",
            "password": secrets.token_hex(24),
            "postgres-password": secrets.token_hex(24),
            "jdbcUrl": "jdbc:postgresql://beer-polaris-postgres:5432/polaris?currentSchema=polaris_schema",
        })
    if secret_key(namespace, "beer-polaris-root", "password") is None:
        password = secrets.token_hex(24)
        write_secret(namespace, "beer-polaris-root", {
            "password": password,
            "bootstrap": f"{REALM},root,{password}",
        })

    credentials = json.loads(run(
        ["aws", "configure", "export-credentials", "--profile", "default", "--format", "process"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout)
    write_secret(namespace, "beer-polaris-s3", {
        "AWS_ACCESS_KEY_ID": credentials["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": credentials["SecretAccessKey"],
        "AWS_SESSION_TOKEN": credentials.get("SessionToken", ""),
    }, update=True)


def admin_token(namespace):
    password = secret_key(namespace, "beer-polaris-root", "password")
    if password is None:
        raise RuntimeError("The project Polaris bootstrap credential is missing.")
    authorization = base64.b64encode(f"root:{password}".encode()).decode("ascii")
    body = urlencode({"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"})
    request = Request(POLARIS_URL + "/api/catalog/v1/oauth/tokens", data=body.encode(), headers={
        "Authorization": f"Basic {authorization}",
        "Polaris-Realm": REALM,
        "Content-Type": "application/x-www-form-urlencoded",
    })
    attempts = 10
    for attempt in range(1, attempts + 1):
        try:
            with POLARIS_HTTP.open(request, timeout=5) as response:
                return json.load(response)["access_token"]
        except HTTPError as error:
            if error.code not in {502, 503, 504} or attempt == attempts:
                raise RuntimeError(f"Polaris token endpoint returned HTTP {error.code}.") from error
        except OSError as error:
            if attempt == attempts:
                raise RuntimeError(f"Could not reach the Polaris API at {POLARIS_URL}: {error}") from error

        print(f"Waiting for the Polaris API at {POLARIS_URL} ({attempt}/{attempts})", flush=True)
        sleep(3)


def provision_catalog(namespace, bucket):
    headers = {
        "Authorization": f"Bearer {admin_token(namespace)}",
        "Polaris-Realm": REALM,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }

    def api(path, method="GET", body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(f"{POLARIS_URL}/api/management/v1{path}", data=data, method=method, headers=headers)
        try:
            with POLARIS_HTTP.open(request, timeout=30) as response:
                payload = response.read()
                return json.loads(payload) if payload else {}
        except HTTPError as error:
            if method == "GET" and error.code == 404:
                return None
            raise RuntimeError(f"Polaris {method} {path} returned HTTP {error.code}.") from error

    catalog_path = f"/catalogs/{bucket}"
    location = f"s3://{bucket}/warehouse/"
    if api(catalog_path) is None:
        api("/catalogs", "POST", {"catalog": {
            "name": bucket,
            "type": "INTERNAL",
            "properties": {"default-base-location": location},
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [location],
                "endpoint": S3_ENDPOINT,
                "endpointInternal": S3_ENDPOINT,
                "pathStyleAccess": True,
                "region": "us-east-1",
                "stsUnavailable": True,
            },
        }})

    if api(f"/principals/{PRINCIPAL}") is None:
        if secret_key(namespace, "beer-polaris-client", "credential") is not None:
            raise RuntimeError("The existing Polaris client secret does not match the metastore.")
        response = api("/principals", "POST", {
            "principal": {"name": PRINCIPAL, "properties": {}},
            "credentialRotationRequired": False,
        })
        credential = response["credentials"]
        write_secret(namespace, "beer-polaris-client", {
            "credential": f"{credential['clientId']}:{credential['clientSecret']}",
        })
    elif secret_key(namespace, "beer-polaris-client", "credential") is None:
        raise RuntimeError("The Polaris principal exists but its Kubernetes client secret is missing.")

    principal_roles = "/principal-roles"
    if api(f"{principal_roles}/{PRINCIPAL_ROLE}") is None:
        api(principal_roles, "POST", {"principalRole": {"name": PRINCIPAL_ROLE, "properties": {}}})

    catalog_roles = f"{catalog_path}/catalog-roles"
    if api(f"{catalog_roles}/{CATALOG_ROLE}") is None:
        api(catalog_roles, "POST", {"catalogRole": {"name": CATALOG_ROLE, "properties": {}}})

    grants_path = f"{catalog_roles}/{CATALOG_ROLE}/grants"
    granted = {grant["privilege"] for grant in api(grants_path).get("grants", [])}
    for privilege in ("CATALOG_MANAGE_METADATA", "CATALOG_MANAGE_CONTENT"):
        if privilege not in granted:
            api(grants_path, "PUT", {"grant": {"type": "catalog", "privilege": privilege}})

    for path, role, kind in [
        (f"/principals/{PRINCIPAL}/principal-roles", PRINCIPAL_ROLE, "principalRole"),
        (f"{principal_roles}/{PRINCIPAL_ROLE}/catalog-roles/{bucket}", CATALOG_ROLE, "catalogRole"),
    ]:
        assigned = {item["name"] for item in api(path).get("roles", [])}
        if role not in assigned:
            api(path, "PUT", {kind: {"name": role}})

    print(f"Polaris service {POLARIS_URL}")
    print(f"Polaris catalog {bucket}")
    print(f"Warehouse {location}")


def main():
    parser = ArgumentParser(description="Provision the beer project's Polaris environment.")
    parser.add_argument("action", choices=("secrets", "catalog"))
    parser.add_argument("bucket")
    args = parser.parse_args()
    namespace = os.environ["KUBERNETES_NAMESPACE"]
    if args.action == "secrets":
        provision_secrets(namespace)
    else:
        provision_catalog(namespace, args.bucket)


if __name__ == "__main__":
    main()
