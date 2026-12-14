import shutil
from importlib import resources
from pathlib import Path

import click


@click.group()
def cli():
    """Manage torrent queues."""


@cli.command()
@click.argument('to', type=click.Path(path_type=Path))
def init(to):
    if to.exists():
        click.confirm("Config already exists. Overwrite?", abort=True)
    else:
        to.parent.mkdir(parents=True, exist_ok=True)


    with resources.as_file(resources.files('tq').joinpath('data', 'config.toml')) as conf:
        shutil.copy(conf, to)

    click.echo(f"Config file written to {to}")
