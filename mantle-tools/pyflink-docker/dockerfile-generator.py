#!/usr/bin/env python3
import textwrap
from optparse import OptionParser
from pathlib import Path


def parse_options():
    parser = OptionParser()
    parser.add_option('-f', dest='flink_version', action='store', type='string')
    parser.add_option('-j', dest='java_version', action='store', type='string')
    options, _ = parser.parse_args()
    if not options.flink_version or not options.java_version:
        parser.error("both -f <flink-version> and -j <java-version> are required")
    return options


def create_docker():
    options = parse_options()

    # Always write next to this script so the generated Dockerfile lands in the
    # directory that is used as the Docker build context, regardless of the
    # caller's working directory.
    dockerfile_path = Path(__file__).resolve().parent / "Dockerfile"

    with open(dockerfile_path, "w") as dockerfile:
        dockerfile.write(textwrap.dedent(f"""\
            FROM flink:{options.flink_version}-java{options.java_version}

            USER root

            RUN apt-get update -y && \\
                # 1. Install baseline python environment and curl
                apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential && \\
                ln -sf /usr/bin/python3 /usr/bin/python && \\
                # 2. Compile and install PyFlink directly from source code
                pip install --no-cache-dir --break-system-packages apache-flink=={options.flink_version} && \\
                # 3. THE CLEANUP: Delete the heavy compilers immediately so they aren't saved to the image
                apt-get purge -y build-essential python3-dev && \\
                apt-get autoremove -y && \\
                apt-get clean && \\
                rm -rf /var/lib/apt/lists/* /root/.cache /tmp/* /var/tmp/*

            USER flink
        """))

    print(f"✨ Success! '{dockerfile_path}' generated.")


if __name__ == "__main__":
    create_docker()
