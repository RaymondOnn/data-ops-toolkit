from pathlib import Path


def download_file(url, local_filename):
    """Download a file from a URL and save it locally."""
    import requests

    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with Path(local_filename).open("wb") as f:
            f.writelines(r.iter_content(chunk_size=8192))
    return local_filename
