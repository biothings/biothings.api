import json
import pathlib
from typing import Callable, Generator, Iterable, Optional
from urllib.parse import parse_qsl, urlparse

from biothings.utils import serializer


def ndjson_parser(
    patterns: Optional[Iterable[str]] = None,
) -> Callable[[str], Generator[dict, None, None]]:
    """
    Create NDJSON Parser given filename patterns

    For use with manifest.json based plugins.
    Caveat: Only handles valid NDJSON (no extra newlines, UTF8, etc.)

    Args:
        patterns: glob-compatible patterns for filenames, like *.ndjson, data*.ndjson

    Returns:
        parser_func: Generator that takes in a data_folder and returns documents from
            NDJSON files that matches the filename patterns
    """
    if patterns is None:
        raise TypeError("Must provide keyword argument patterns to" "match files for NDJSON Parser")

    def ndjson_parser_func(data_folder):
        work_dir = pathlib.Path(data_folder)
        for pattern in patterns:
            for filename in work_dir.glob(pattern):
                with open(filename, "rb") as f:
                    for line in f:
                        doc = serializer.load_json(line)
                        yield doc

    return ndjson_parser_func


def json_array_parser(
    patterns: Optional[Iterable[str]] = None,
) -> Callable[[str], Generator[dict, None, None]]:
    """
    Create JSON Array Parser given filename patterns

    For use with manifest.json based plugins. The data comes in a JSON that is
    an JSON array, containing multiple documents.

    Args:
        patterns: glob-compatible patterns for filenames, like *.json, data*.json

    Returns:
        parser_func
    """
    if patterns is None:
        raise TypeError("Must provide keyword argument patterns to" "match files for JSON Array Parser")

    def json_array_parser(data_folder):
        work_dir = pathlib.Path(data_folder)
        for pattern in patterns:
            for filename in work_dir.glob(pattern):
                with open(filename, "r") as f:
                    data = serializer.load_json(f.read())
                    try:
                        iterator = iter(data)
                    except TypeError:
                        raise RuntimeError(f"{filename} does not contain a valid" "JSON Array")
                    for doc in iterator:
                        yield doc

    return json_array_parser


def docker_source_info_parser(url):
    """
    :param url: file url include docker connection string
        format: docker://CONNECTION_NAME?image=DOCKER_IMAGE&tag=TAG&dump_command="python run.py"&path=/path/to/file
        the CONNECTION_NAME must be defined in the biothings Hub config.
        example:
        docker://CONNECTION_NAME?image=docker_image&tag=docker_tag&dump_command="python run.py"&path=/path/to/file
        docker://CONNECTION_NAME?image=docker_image&tag=docker_tag&dump_command="python run.py"&path=/path/to/file
        docker://CONNECTION_NAME?image=docker_image&tag=docker_tag&dump_command="python run.py"&path=/path/to/file
        docker"//CONNECTION_NAME?image=docker_image&tag=docker_tag&dump_command="python run.py"&path=/path/to/file
    :return:

    """
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query))
    image = query.get("image")
    image_tag = query.get("tag")
    dump_command = query.get("dump_command")
    keep_container = query.get("keep_container")
    container_name = query.get("container_name")
    get_version_cmd = query.get("get_version_cmd")
    named_volumes = query.get("named_volumes")
    volumes = query.get("volumes")
    if volumes:
        volumes = json.loads(volumes)
    if named_volumes:
        named_volumes = json.loads(named_volumes)
    if keep_container:
        keep_container = keep_container.lower() in {"true", "yes", "1", "y"}
    if dump_command:
        dump_command = dump_command.strip('"')
    if get_version_cmd:
        get_version_cmd = get_version_cmd.strip('"')
    if not image_tag:
        image_tag = "latest"
    docker_image = image and f"{image}:{image_tag}" or None
    source_config = {
        "docker_image": docker_image,
        "path": query.get("path"),
        "dump_command": dump_command,
        "connection_name": parsed.netloc,
        "container_name": container_name,
        "keep_container": keep_container,
        "get_version_cmd": get_version_cmd,
        "volumes": volumes,
        "named_volumes": named_volumes,
    }
    if keep_container is None:
        # remove keep_container if not set, so that later we can check its value from image/container metadata
        source_config.pop("keep_container")
    return source_config


def kubernetes_source_info_parser(url):
    """
    Parse a k8s:// url into KubernetesJobDumper parameters.

    :param url: one of
        k8s://CONNECTION_NAME?namespace=NAMESPACE&podtemplate=POD_TEMPLATE_NAME&path=/path/to/file&start_timeout=900&wait_timeout=21600&keep_job=false  # NOQA
        k8s://CONNECTION_NAME?namespace=NAMESPACE&podtemplate=OWN_TEMPLATE,SHARED_TEMPLATE&image=IMAGE&tag=TAG&memory=4Gi&path=/path/to/file  # NOQA
        k8s://CONNECTION_NAME?namespace=NAMESPACE&image=IMAGE&tag=TAG&command=["python","run.py"]&path=/path/to/file  # NOQA
        CONNECTION_NAME must be a key of KUBERNETES_CONFIG.
    :return: dict of parameters. podtemplate_names is the list of the comma-separated podtemplate names.
        memory, keep_job, wait_timeout and start_timeout are left out when unset.
    """
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query))
    image = query.get("image")
    image_tag = query.get("tag")
    command = query.get("command")
    if command:
        command = json.loads(command)
    keep_job = query.get("keep_job")
    if keep_job:
        keep_job = keep_job.lower() in {"true", "yes", "1", "y"}
    wait_timeout = query.get("wait_timeout")
    if wait_timeout:
        wait_timeout = int(wait_timeout)
    start_timeout = query.get("start_timeout")
    if start_timeout:
        start_timeout = int(start_timeout)
    if not image_tag:
        image_tag = "latest"
    job_image = image and f"{image}:{image_tag}" or None
    source_config = {
        "namespace": query.get("namespace"),
        "podtemplate_names": [name.strip() for name in (query.get("podtemplate") or "").split(",") if name.strip()],
        "job_image": job_image,
        "command": command,
        "memory": query.get("memory"),
        "path": query.get("path"),
        "connection_name": parsed.netloc,
        "keep_job": keep_job,
        "wait_timeout": wait_timeout,
        "start_timeout": start_timeout,
    }
    for optional in ("memory", "keep_job", "wait_timeout", "start_timeout"):
        if source_config[optional] is None:
            del source_config[optional]
    return source_config
