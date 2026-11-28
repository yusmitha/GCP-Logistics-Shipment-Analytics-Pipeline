"""Packages the shared pipeline code so Dataflow workers can import ``pipelines.*``.

Passed to Dataflow with ``--setup_file ./setup.py``. Workers already have
apache-beam installed, so only light runtime deps are listed here.
"""

from setuptools import find_packages, setup

setup(
    name="logistics-pipelines",
    version="0.1.0",
    packages=find_packages(include=["pipelines", "pipelines.*"]),
    package_data={"pipelines": ["schemas/*.json"]},
    include_package_data=True,
    install_requires=[],
)
