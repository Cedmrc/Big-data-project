from argparse import ArgumentParser
from hashlib import sha256
from os import environ
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory
from zipfile import ZipFile

RAW_FILE = "beer_profile_and_ratings.csv"
RAW_BYTES = 1_249_676
RAW_SHA256 = "addc880893b788bf916d5c4bf28506c4d2b73bb250f92de32ae73520f7b092e9"


def read_original_csv(archive_path):
    with ZipFile(archive_path) as archive:
        if archive.getinfo(RAW_FILE).file_size != RAW_BYTES:
            raise ValueError(f"{RAW_FILE} has an unexpected size.")
        payload = archive.read(RAW_FILE)

    if sha256(payload).hexdigest() != RAW_SHA256:
        raise ValueError(f"{RAW_FILE} does not match the project reference copy.")
    return payload


def main():
    parser = ArgumentParser(description="Publish the original beer ratings CSV to Bronze.")
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    payload = read_original_csv(args.archive)
    bucket = environ["BEER_BUCKET"]
    endpoint = environ["S3_ENDPOINT"]
    destination = f"s3://{bucket}/bigdata_project/raw/{RAW_FILE}"

    with TemporaryDirectory(prefix="beer-bronze-") as directory:
        local_csv = Path(directory) / RAW_FILE
        local_csv.write_bytes(payload)
        run(
            [
                "aws", "--profile", "default", "--endpoint-url", endpoint,
                "--region", "us-east-1", "s3", "cp", str(local_csv), destination,
            ],
            check=True,
        )

    print(f"Bronze input published {destination}")
    print(f"Raw bytes {len(payload)}")
    print(f"Raw SHA-256 {RAW_SHA256}")


if __name__ == "__main__":
    main()
