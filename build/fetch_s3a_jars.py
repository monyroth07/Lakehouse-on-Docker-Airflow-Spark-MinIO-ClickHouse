import re
import sys
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

POM_NS = {"m": "http://maven.apache.org/POM/4.0.0"}
PLACEHOLDER = re.compile(r"\$\{([^}]+)\}")
RUNTIME_SCOPES = {"compile", "runtime"}


def fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=300) as response:
        return response.read()


def artifact_url(repo: str, group: str, artifact: str, version: str, extension: str) -> str:
    return f"{repo}/{group.replace('.', '/')}/{artifact}/{version}/{artifact}-{version}.{extension}"


def text_of(element: ET.Element, tag: str) -> str:
    child = element.find(f"m:{tag}", POM_NS)
    return (child.text or "").strip() if child is not None else ""


def resolve(value: str, properties: dict[str, str]) -> str:
    for _ in range(10):
        resolved = PLACEHOLDER.sub(lambda m: properties.get(m.group(1), m.group(0)), value)
        if resolved == value:
            break
        value = resolved
    if PLACEHOLDER.search(value):
        raise SystemExit(f"cannot resolve maven property in '{value}'")
    return value


def detect_hadoop_version(jars_dir: Path) -> str:
    for jar in sorted(jars_dir.glob("hadoop-client-api-*.jar")):
        match = re.fullmatch(r"hadoop-client-api-(.+)\.jar", jar.name)
        if match:
            return match.group(1)
    raise SystemExit(f"hadoop-client-api jar not found in {jars_dir}")


def managed_versions(project_pom: ET.Element, hadoop_version: str) -> dict[tuple[str, str], str]:
    properties = {"project.version": hadoop_version}
    properties_node = project_pom.find("m:properties", POM_NS)
    if properties_node is not None:
        for prop in properties_node:
            properties[prop.tag.split("}", 1)[-1]] = (prop.text or "").strip()
    versions = {}
    for dep in project_pom.findall("m:dependencyManagement/m:dependencies/m:dependency", POM_NS):
        version = text_of(dep, "version")
        if version:
            versions[(text_of(dep, "groupId"), text_of(dep, "artifactId"))] = version
    return {key: resolve(version, properties) for key, version in versions.items() if key[0].startswith("software.amazon")}


def s3a_artifacts(repo: str, hadoop_version: str) -> list[tuple[str, str, str]]:
    project_pom = ET.fromstring(fetch(artifact_url(repo, "org.apache.hadoop", "hadoop-project", hadoop_version, "pom")))
    aws_pom = ET.fromstring(fetch(artifact_url(repo, "org.apache.hadoop", "hadoop-aws", hadoop_version, "pom")))
    managed = managed_versions(project_pom, hadoop_version)
    artifacts = [("org.apache.hadoop", "hadoop-aws", hadoop_version)]
    for dep in aws_pom.findall("m:dependencies/m:dependency", POM_NS):
        group, artifact = text_of(dep, "groupId"), text_of(dep, "artifactId")
        scope = text_of(dep, "scope") or "compile"
        if not group.startswith("software.amazon") or scope not in RUNTIME_SCOPES:
            continue
        version = text_of(dep, "version") or managed.get((group, artifact))
        if not version or "${" in version:
            raise SystemExit(f"no version found for {group}:{artifact}")
        artifacts.append((group, artifact, version))
    return artifacts


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: fetch_s3a_jars.py <spark-jars-dir> <maven-repo-url>")
    jars_dir = Path(sys.argv[1])
    repo = sys.argv[2].rstrip("/")
    hadoop_version = detect_hadoop_version(jars_dir)
    print(f"spark bundles hadoop {hadoop_version}")
    for group, artifact, version in s3a_artifacts(repo, hadoop_version):
        target = jars_dir / f"{artifact}-{version}.jar"
        if target.exists():
            print(f"present {target.name}")
            continue
        target.write_bytes(fetch(artifact_url(repo, group, artifact, version, "jar")))
        print(f"added {target.name}")


if __name__ == "__main__":
    main()
