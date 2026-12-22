from pathlib import Path

from setuptools import find_packages, setup

from utils import __version__

_REQUIREMENTS = []
for _line in (
    (Path(__file__).parent / "requirements.txt")
    .read_text(encoding="utf-8")
    .splitlines()
):
    _line = _line.strip()
    if not _line or _line.startswith("#"):
        continue
    if _line.startswith(("http://", "https://")):
        _line = f"pyrogram @ {_line}"
    _REQUIREMENTS.append(_line)

setup(
    name="telegram-media-downloader",
    version=__version__,
    author="tangyoha",
    author_email="tangyoha@outlook.com",
    description="A simple script to download media from telegram",
    url="https://github.com/tangyoha/telegram_media_downloader",
    download_url="https://github.com/tangyoha/telegram_media_downloader/releases/latest",
    py_modules=["media_downloader"],
    packages=find_packages(exclude=("tests*", "web-ui*")),
    package_data={
        "module": [
            "static/ui/*",
            "static/ui/assets/*",
        ]
    },
    include_package_data=True,
    install_requires=_REQUIREMENTS,
    license_files=("LICENSE",),
    classifiers=[
        "Development Status :: 5 - Production/Stable",
        "Environment :: Console",
        "Operating System :: OS Independent",
        "Intended Audience :: Developers",
        "Intended Audience :: End Users/Desktop",
        "Intended Audience :: Science/Research",
        "License :: OSI Approved :: MIT License",
        "Natural Language :: English",
        "Programming Language :: Python",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "Topic :: Internet",
        "Topic :: Communications",
        "Topic :: Communications :: Chat",
        "Topic :: Software Development :: Libraries",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
    project_urls={
        "Tracker": "https://github.com/tangyoha/telegram_media_downloader/issues",
        "Community": "https://t.me/TeegramMediaDownload",
        "Source": "https://github.com/tangyoha/telegram_media_downloader",
    },
    python_requires=">=3.11",
)
