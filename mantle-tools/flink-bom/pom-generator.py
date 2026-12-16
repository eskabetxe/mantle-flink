#!/usr/bin/env python3
import os
import sys
import re
import hashlib
import tarfile
import urllib.request
import xml.etree.ElementTree as ET
from xml.dom import minidom
import shutil
import ssl

# ==========================================
# 1. SETUP & AUTOMATED DOWNLOAD
# ==========================================
if len(sys.argv) < 2:
    print("❌ Error: You must provide a Flink version.")
    print("👉 Example: python3 pom-generator.py 2.3.0 [bom-revision]")
    sys.exit(1)

flink_version = sys.argv[1]
# The BOM is versioned by the Flink version it describes. Maven Central releases
# are immutable, so rebuilding the same Flink version (e.g. after fixing a
# generator bug) must use a new revision: 2.3.0, 2.3.0.1, 2.3.0.2, ...
bom_revision = sys.argv[2] if len(sys.argv) > 2 else None
if bom_revision is not None and not bom_revision.isdigit():
    print("❌ Error: bom-revision must be numeric (e.g. 1).")
    sys.exit(1)
bom_version = flink_version if not bom_revision else f"{flink_version}.{bom_revision}"
scala_version = "scala_2.12"

# dlcdn.apache.org is the fast CDN but only mirrors current releases;
# archive.apache.org keeps every release forever but deliberately
# throttles bandwidth on it, so prefer dlcdn and fall back to archive.
MIRROR_BASES = [
    "https://dlcdn.apache.org/flink",
    "https://archive.apache.org/dist/flink",
]

src_path = f"flink-{flink_version}/flink-{flink_version}-src.tgz"
bin_path = f"flink-{flink_version}/flink-{flink_version}-bin-{scala_version}.tgz"
src_tar, bin_tar = f"flink-{flink_version}-src.tgz", f"flink-{flink_version}-bin.tgz"
src_dir, bin_dir = f"flink-{flink_version}-src", f"flink-{flink_version}-bin"

ssl._create_default_https_context = ssl._create_unverified_context

def _resolve_url(path):
    for base in MIRROR_BASES:
        url = f"{base}/{path}"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=10) as resp:
                if resp.status == 200:
                    return url
        except Exception:
            continue
    raise FileNotFoundError(f"Could not find {path} on any mirror: {MIRROR_BASES}")

_last_reported_pct = -1

def _report_progress(block_num, block_size, total_size):
    global _last_reported_pct
    if total_size <= 0:
        return
    downloaded = block_num * block_size
    pct = min(100, downloaded * 100 // total_size)
    if pct != _last_reported_pct:
        _last_reported_pct = pct
        print(f"\r    {pct:3d}% ({downloaded // (1024 * 1024)} MB / {total_size // (1024 * 1024)} MB)", end="", flush=True)

def _resolve_properties(text, properties, max_passes=5):
    for _ in range(max_passes):
        new_text = re.sub(r'\$\{([\w.\-]+)\}', lambda m: properties.get(m.group(1), m.group(0)), text)
        if new_text == text:
            return new_text
        text = new_text
    return text

def _verify_checksum(file_path, url):
    checksum_url = url + ".sha512"
    try:
        with urllib.request.urlopen(checksum_url) as resp:
            expected = resp.read().decode().split()[0].strip().lower()
    except Exception:
        print(f"⚠️  Could not fetch {checksum_url}, skipping checksum verification.")
        return True

    sha512 = hashlib.sha512()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha512.update(chunk)

    if sha512.hexdigest().lower() != expected:
        print(f"❌ Checksum mismatch for {file_path}")
        return False
    return True

def download_and_extract(path, tar_name, extract_folder):
    if os.path.exists(extract_folder):
        return

    if not os.path.exists(tar_name):
        url = _resolve_url(path)
        tmp_name = tar_name + ".part"
        print(f"⬇️  Downloading {tar_name} from {url}...")
        try:
            urllib.request.urlretrieve(url, tmp_name, reporthook=_report_progress)
            print()
            if not _verify_checksum(tmp_name, url):
                raise ValueError(f"checksum verification failed for {tar_name}")
        except BaseException:
            if os.path.exists(tmp_name):
                os.remove(tmp_name)
            raise
        os.rename(tmp_name, tar_name)

    print(f"📦 Extracting {tar_name}...")
    try:
        with tarfile.open(tar_name, "r:gz") as tar:
            os.makedirs(extract_folder, exist_ok=True)
            for member in tar.getmembers():
                parts = member.name.split('/', 1)
                if len(parts) > 1:
                    member.name = parts[1]
                    tar.extract(member, path=extract_folder)
    except (tarfile.TarError, EOFError):
        # A partially/corrupted tar must not be left behind looking "complete" -
        # otherwise the next run's os.path.exists(tar_name) check skips
        # re-downloading it and just fails again on extraction.
        os.remove(tar_name)
        shutil.rmtree(extract_folder, ignore_errors=True)
        raise

print("🚀 Starting Unified Root-Seed BOM generation...")
download_and_extract(src_path, src_tar, src_dir)
download_and_extract(bin_path, bin_tar, bin_dir)

# ==========================================
# 2. SOURCE PARSING & GRAPH BUILDING
# ==========================================
print(f"🔍 Parsing Source Code POMs...")
deps_graph = {}
valid_bom_artifacts = set()
scala_binary_version = None

root_properties = {}
# flink-shaded is released as its own separate Apache project, so it never
# appears as a module under the Flink source tree - the only place its
# artifacts and their versions are declared is the root pom's own
# dependencyManagement.
shaded_dependencies = []

root_pom_path = os.path.join(src_dir, 'pom.xml')
if os.path.exists(root_pom_path):
    try:
        root_pom_tree = ET.parse(root_pom_path)
        root_pom_node = root_pom_tree.getroot()
        for elem in root_pom_node.iter():
            if '}' in elem.tag:
                elem.tag = elem.tag.split('}', 1)[1]

        properties_node = root_pom_node.find('properties')
        if properties_node is not None:
            for prop in properties_node:
                if prop.text:
                    root_properties[prop.tag] = prop.text.strip()
            if 'scala.binary.version' in root_properties:
                scala_binary_version = root_properties['scala.binary.version']

        dep_mgmt_deps_node = root_pom_node.find('dependencyManagement/dependencies')
        if dep_mgmt_deps_node is not None:
            for dep in dep_mgmt_deps_node.findall('dependency'):
                group_node = dep.find('groupId')
                art_id_node = dep.find('artifactId')
                version_node = dep.find('version')
                if (group_node is not None and group_node.text and group_node.text.strip() == 'org.apache.flink'
                        and art_id_node is not None and art_id_node.text and art_id_node.text.strip().startswith('flink-shaded-')
                        and version_node is not None and version_node.text):
                    resolved_version = _resolve_properties(version_node.text.strip(), root_properties)
                    shaded_dependencies.append((art_id_node.text.strip(), resolved_version))
    except Exception:
        pass

if not scala_binary_version:
    print("⚠️  Could not find scala.binary.version in source pom.xml, falling back to version from binary distribution name.")
    scala_binary_version = scala_version.replace("scala_", "")

_scala_suffix_re = re.compile(r'_(\$\{scala\.binary\.version\}|' + re.escape(scala_binary_version) + r')$')

def _canonical_artifact_id(artifact_id):
    # Some modules' own Maven artifactId carries a "_${scala.binary.version}"
    # suffix (e.g. flink-dist_${scala.binary.version}), but their assembled
    # physical jar drops it (flink-dist-<version>.jar). Normalize both spellings
    # to the same key so graph traversal isn't blind to one of them.
    return _scala_suffix_re.sub('', artifact_id)

test_jar_artifacts = set()

for root_dir, dirs, files in os.walk(src_dir):
    if 'pom.xml' in files:
        pom_path = os.path.join(root_dir, 'pom.xml')
        try:
            tree = ET.parse(pom_path)
            root_node = tree.getroot()
            for elem in root_node.iter():
                if '}' in elem.tag:
                    elem.tag = elem.tag.split('}', 1)[1]

            art_node = root_node.find('artifactId')
            packaging_node = root_node.find('packaging')
            is_pom = packaging_node is not None and packaging_node.text.strip().lower() == 'pom'

            if art_node is not None and art_node.text:
                art_id = art_node.text.strip()

                deps = []
                deps_node = root_node.find('dependencies')
                if deps_node is not None:
                    for dep in deps_node.findall('dependency'):
                        dep_art = dep.find('artifactId')
                        if dep_art is not None and dep_art.text:
                            deps.append(dep_art.text.strip())
                deps_graph[art_id] = deps

                canonical_id = _canonical_artifact_id(art_id)
                if canonical_id != art_id:
                    deps_graph.setdefault(canonical_id, deps)

                for goal in root_node.iter('goal'):
                    if goal.text and goal.text.strip() == 'test-jar':
                        test_jar_artifacts.add(art_id)
                        break

                if not is_pom:
                    valid_bom_artifacts.add(art_id)
        except Exception:
            continue

# ==========================================
# 3. THE PHYSICAL TRUTH (Seed Generation)
# ==========================================
print("🧠 Executing Binary Scan for physical JARs (Uber JARs, Plugins, Core)...")
# We start the seed with the architectural base to ensure nothing is missed
seed_artifacts = set(["flink-dist", "flink-clients"])
jar_pattern = re.compile(r'^(flink-.*?)-' + re.escape(flink_version) + r'.*\.jar$')

for folder in ["lib", "opt", "plugins"]:
    target_path = os.path.join(bin_dir, folder)
    if os.path.exists(target_path):
        for root_dir, dirs, files in os.walk(target_path):
            for file in files:
                if file.endswith(".jar"):
                    match = jar_pattern.match(file)
                    if match:
                        seed_artifacts.add(match.group(1))

# ==========================================
# 4. MATHEMATICAL GRAPH TRAVERSAL
# ==========================================
print("🧠 Executing Graph Traversal to mathematically unpack shaded/transitive dependencies...")
final_provided_artifacts = set()
queue = list(seed_artifacts)

while queue:
    curr = queue.pop(0)
    if curr not in final_provided_artifacts:
        final_provided_artifacts.add(curr)
        queue.extend(deps_graph.get(curr, []))

# ==========================================
# 5. BUILD THE BOM XML
# ==========================================
print("🏗️ Building the BOM...")
root = ET.Element("project", {
    "xmlns": "http://maven.apache.org/POM/4.0.0",
    "xmlns:xsi": "http://www.w3.org/2001/XMLSchema-instance",
    "xsi:schemaLocation": "http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd"
})

ET.SubElement(root, "modelVersion").text = "4.0.0"
# ==========================================
# PARENT POM
# ==========================================
# Deliberate decision: the generated BOM keeps an external parent instead of
# inheriting `pro.boto.mantle:mantle-parent` from this repo, or inlining the
# publishing config into a parentless pom.
#   * The BOM is versioned by the Flink release (2.3.0, 2.3.0.1, ...) and is
#     built outside the Maven reactor, while mantle-parent is versioned by
#     ${revision} and moves with the libraries. A released, immutable BOM
#     cannot inherit a SNAPSHOT parent.
#   * pro.boto:boto:1.0.0 is published and immutable on Maven Central
#     (https://github.com/eskabetxe/proboto-pom), so the generated pom stays
#     reproducible from this tree alone.
# Only distributionManagement and the central-publishing-maven-plugin config are
# inherited from it. If that parent changes, bump PUBLISHING_PARENT below.
PUBLISHING_PARENT = {
    "groupId": "pro.boto",
    "artifactId": "boto",
    "version": "1.0.0",
}

parent_node = ET.SubElement(root, "parent")
ET.SubElement(parent_node, "groupId").text = PUBLISHING_PARENT["groupId"]
ET.SubElement(parent_node, "artifactId").text = PUBLISHING_PARENT["artifactId"]
ET.SubElement(parent_node, "version").text = PUBLISHING_PARENT["version"]

ET.SubElement(root, "groupId").text = "pro.boto.mantle"
ET.SubElement(root, "artifactId").text = "mantle-flink-bom"
ET.SubElement(root, "version").text = bom_version
ET.SubElement(root, "packaging").text = "pom"
ET.SubElement(root, "name").text = f"Mantle Flink BOM for Apache Flink {flink_version}"
ET.SubElement(root, "description").text = (
    f"Dependency management for the artifacts of Apache Flink {flink_version}, "
    "marking the ones provided by the runtime."
)

properties_node = ET.SubElement(root, "properties")
ET.SubElement(properties_node, "flink.version").text = flink_version
ET.SubElement(properties_node, "scala.binary.version").text = scala_binary_version

dependency_management = ET.SubElement(root, "dependencyManagement")
dependencies_node = ET.SubElement(dependency_management, "dependencies")

skip_keywords = ["plugin", "archetype", "parent", "test", "benchmark", "e2e", "qa"]
added_count, provided_count = 0, 0

for artifact_id in sorted(valid_bom_artifacts):
    if not artifact_id.startswith("flink-"):
        continue
    lower_id = artifact_id.lower()
    # Reusable test-support libraries follow Flink's own "*-test-utils*" naming
    # convention (flink-test-utils, flink-test-utils-junit, flink-connector-test-utils,
    # ...) and are meant to be consumed with <scope>test</scope>, unlike Flink's
    # internal test-harness modules (flink-yarn-tests, flink-quickstart-test,
    # flink-architecture-tests-*, ...) which the "test" skip keyword should still catch.
    is_test_utils = "test-utils" in lower_id
    if not is_test_utils and any(kw in lower_id for kw in skip_keywords):
        continue

    dep = ET.SubElement(dependencies_node, "dependency")
    ET.SubElement(dep, "groupId").text = "org.apache.flink"
    ET.SubElement(dep, "artifactId").text = artifact_id
    ET.SubElement(dep, "version").text = "${flink.version}"

    if is_test_utils:
        # Take priority over the "provided" check below: the graph traversal that
        # builds final_provided_artifacts follows every declared <dependency>
        # regardless of its own <scope>, so a test-utils artifact can get pulled
        # in there just because some provided module test-depends on it.
        ET.SubElement(dep, "scope").text = "test"
    elif artifact_id in final_provided_artifacts:
        ET.SubElement(dep, "scope").text = "provided"
        provided_count += 1

    added_count += 1

    if artifact_id in test_jar_artifacts:
        # This module also attaches a secondary "-tests.jar" via maven-jar-plugin's
        # test-jar goal (e.g. flink-streaming-java's MiniCluster test helpers),
        # commonly reused by downstream projects' own tests.
        test_dep = ET.SubElement(dependencies_node, "dependency")
        ET.SubElement(test_dep, "groupId").text = "org.apache.flink"
        ET.SubElement(test_dep, "artifactId").text = artifact_id
        ET.SubElement(test_dep, "version").text = "${flink.version}"
        ET.SubElement(test_dep, "classifier").text = "tests"
        ET.SubElement(test_dep, "scope").text = "test"
        added_count += 1

added_artifact_ids = valid_bom_artifacts
for artifact_id, resolved_version in shaded_dependencies:
    if artifact_id in added_artifact_ids:
        continue
    dep = ET.SubElement(dependencies_node, "dependency")
    ET.SubElement(dep, "groupId").text = "org.apache.flink"
    ET.SubElement(dep, "artifactId").text = artifact_id
    ET.SubElement(dep, "version").text = resolved_version
    ET.SubElement(dep, "scope").text = "provided"
    added_count += 1
    provided_count += 1

xml_str = ET.tostring(root, encoding="utf-8")
parsed_xml = minidom.parseString(xml_str)
pretty_xml = parsed_xml.toprettyxml(indent="    ")

output_filename = f"pom.xml"
with open(output_filename, "w", encoding="utf-8") as f:
    f.write(pretty_xml)

print("🧹 Cleaning up workspace...")
for item in [src_tar, bin_tar, src_dir, bin_dir]:
    if os.path.exists(item):
        shutil.rmtree(item) if os.path.isdir(item) else os.remove(item)

print(f"✨ Success! '{output_filename}' generated for {bom_version} with {added_count} dependencies.")