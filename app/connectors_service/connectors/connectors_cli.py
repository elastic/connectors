#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""
Command Line Interface.

This is the main entry point of the framework. When the project is installed as
a Python package, an `elastic-ingest` executable is added in the PATH and
executes the `main` function of this module, which starts the service.
"""

import asyncio
import json
import os

import click
import yaml
from colorama import Fore, Style
from elastic_transport.client_utils import url_to_node_config
from simple_term_menu import TerminalMenu
from tabulate import tabulate

from connectors import __version__  # NOQA
from connectors.cli.auth import CONFIG_FILE_PATH, Auth
from connectors.cli.connector import Connector
from connectors.cli.index import Index
from connectors.cli.job import Job
from connectors.config import _default_config
from connectors.es import DEFAULT_LANGUAGE

__all__ = ["main"]


def load_config(ctx, config):
    if config:
        return yaml.safe_load(config)
    elif os.path.isfile(CONFIG_FILE_PATH):
        with open(CONFIG_FILE_PATH, "r") as f:
            return yaml.safe_load(f.read())
    elif ctx.invoked_subcommand == "login":
        pass
    else:
        msg = f"{CONFIG_FILE_PATH} was not found."
        raise FileNotFoundError(msg)


class LazyConfig:
    def __init__(self, ctx, config):
        self.ctx = ctx
        self.config = config
        self.value = None

    def __getitem__(self, key):
        if self.value is None:
            try:
                self.value = load_config(self.ctx, self.config)
            except (FileNotFoundError, yaml.YAMLError) as error:
                message = f"{error} Run `connectors login` first, or make sure that the config is either present at the default location ({CONFIG_FILE_PATH}) or it's passed via the '-c' or '--config' option."
                raise click.ClickException(message) from error

            elasticsearch_config = (
                self.value.get("elasticsearch")
                if isinstance(self.value, dict)
                else None
            )
            elasticsearch_host = (
                elasticsearch_config.get("host")
                if isinstance(elasticsearch_config, dict)
                else None
            )
            valid_elasticsearch_host = False
            if isinstance(elasticsearch_host, str) and elasticsearch_host.strip():
                try:
                    url_to_node_config(
                        elasticsearch_host,
                        use_default_ports_for_scheme=True,
                    )
                except ValueError:
                    pass
                else:
                    valid_elasticsearch_host = True
            if (
                not isinstance(elasticsearch_config, dict)
                or not isinstance(elasticsearch_host, str)
                or not elasticsearch_host.strip()
                or not valid_elasticsearch_host
            ):
                message = (
                    "The config file is empty or invalid. Run `connectors login` first."
                )
                raise click.ClickException(message)

            if not isinstance(self.value, dict):
                message = (
                    "The config file is empty or invalid. Run `connectors login` first."
                )
                raise click.ClickException(message)

        return self.value[key]


# Main group
@click.group(
    invoke_without_command=True,
    context_settings={"help_option_names": ["-h", "--help"]},
)
@click.version_option(__version__, "-v", "--version", message="%(version)s")
@click.option("-c", "--config", type=click.File("rb"))
@click.pass_context
def cli(ctx, config):
    # print help page if no subcommands provided
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())
        return

    ctx.ensure_object(dict)
    ctx.obj["config"] = LazyConfig(ctx, config)


@click.command(help="Authenticate Connectors CLI with an Elasticsearch instance")
@click.option("--host", prompt="Elastic host")
@click.option(
    "--method",
    type=click.Choice(["basic", "apikey"]),
    default="basic",
    help="Authentication method",
)
def login(host, method):
    if method == "basic":
        username = click.prompt("Username")
        password = click.prompt("Password", hide_input=True)
        auth = Auth(host, username, password)
    else:
        api_key = click.prompt("API key", hide_input=True)
        auth = Auth(host, api_key=api_key)

    if auth.is_config_present():
        click.confirm(
            click.style(
                "Config is already present. Are you sure you want to override it?",
                fg="yellow",
            ),
            abort=True,
        )
    if auth.authenticate():
        click.echo(click.style("Authentication successful", fg="green"))
    else:
        click.echo("")
        click.echo(
            click.style(
                "Authentication failed. Please check your credentials.", fg="red"
            ),
            err=True,
        )
    return


cli.add_command(login)


# Connector group
# invoke_without_command + manual help keeps exit code 0 on bare `connector`
# (Click 8.2+ no_args_is_help would exit 2).
@click.group(invoke_without_command=True, help="Connectors management")
@click.pass_context
def connector(ctx):
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


@click.command(name="list", help="List all existing connectors")
@click.pass_obj
def list_connectors(obj):
    connector = Connector(config=obj["config"]["elasticsearch"])
    coro = connector.list_connectors()

    try:
        connectors = asyncio.run(coro)
        click.echo("")
        if len(connectors) == 0:
            click.echo("No connectors found")
            return

        click.echo(f"Showing {len(connectors)} connectors \n")

        table_rows = []
        for connector in connectors:
            formatted_connector = [
                click.style(connector.id, fg="green"),
                click.style(connector.index_name, fg="white"),
                click.style(connector.service_type, fg="white"),
                click.style(connector.status.value, fg="white"),
                click.style(connector.last_sync_status.value, fg="white"),
            ]
            table_rows.append(formatted_connector)

        click.echo(
            tabulate(
                table_rows,
                headers=[
                    "ID",
                    "Index name",
                    "Service type",
                    "Status",
                    "Last sync job status",
                ],
            )
        )
    except asyncio.CancelledError as e:
        click.echo(e)


language_keys = [DEFAULT_LANGUAGE]


# Support blank values for languge
def validate_language(ctx, param, value):
    if value not in language_keys:
        return None

    return value


# override click's default 'choices' prompt with something a bit nicer
def interactive_service_type_prompt():
    options = list(_default_config()["sources"].keys())
    print(f"{Fore.GREEN}?{Style.RESET_ALL} Service type:")  # noqa: T201
    result = TerminalMenu(
        options,
        menu_cursor_style=("fg_green",),
        clear_menu_on_exit=False,
        show_search_hint=True,
    ).show()
    if not isinstance(result, int):
        raise click.Abort()
    return options[result]


@click.command(help="Creates a new connector and a search index")
@click.option(
    "--index-name",
    prompt=f"{click.style('?', fg='green')} Index name",
    help="Name of the index. If the connector will be native, `search-` will be prepended to the index name.",
)
@click.option(
    "--service-type",
    prompt=False,
    default=interactive_service_type_prompt,
)
@click.option(
    "--index-language",
    prompt=f"{click.style('?', fg='green')} Index language (leave empty for universal) {language_keys}",
    default="",
    callback=validate_language,
)
@click.option(
    "--native",
    "is_native",
    default=False,
    is_flag=True,
    help="Create a native connector rather than a connector client.",
)
@click.option(
    "--from-index",
    default=False,
    is_flag=True,
    help="Create a connector from an index that already exists. Each index can only have one connector. All current docs for the index will be deleted during the first sync.",
)
@click.option(
    "--from-file",
    type=click.Path(exists=True),
    help="Use a JSON file to supply the connector configuration.",
)
@click.option(
    "--update-config",
    default=False,
    is_flag=True,
    help="Update the config file with the new non-native connector configuration.",
)
@click.option(
    "--connector-service-config",
    type=click.Path(),
    default="config.yml",
    help="Path to the connector service config file. Used in combination with --update-config flag.",
)
@click.option(
    "--name",
    prompt=f"{click.style('?', fg='green')} Connector name",
    help="Connector name",
)
@click.pass_obj
def create(
    obj,
    index_name,
    service_type,
    index_language,
    is_native,
    from_index,
    from_file,
    update_config,
    connector_service_config,
    name,
):
    connector_configuration = {}
    if from_file:
        with open(from_file) as fd:
            connector_configuration = json.load(fd)

    index = Index(config=obj["config"]["elasticsearch"])
    connector = Connector(obj["config"]["elasticsearch"])
    configuration = connector.service_type_configuration(
        source_class=_default_config()["sources"][service_type]
    )

    def prompt():
        if from_file:
            if key in connector_configuration:
                return connector_configuration[key]
            else:
                click.echo(f"{item['label']} is not found in {from_file}")
                raise click.Abort()

        return click.prompt(
            f"{click.style('?', fg='green')} {item['label']}",
            default=item.get("value", None),
            hide_input=True if item.get("sensitive") is True else False,
        )

    index_exists, connector_exists = index.index_or_connector_exists(index_name)

    if index_exists and not from_index:
        click.echo(
            click.style(
                f"Index for {index_name} already exists. Include the flag `--from-index` to create a connector for this index.",
                fg="red",
            ),
            err=True,
        )
        raise click.Abort()

    if not index_exists and from_index:
        click.echo(
            click.style(
                "The flag `--from-index` was provided but index doesn't exist.",
                fg="red",
            ),
            err=True,
        )
        raise click.Abort()

    if connector_exists:
        click.echo(
            click.style("This index is already a connector.", fg="red"),
            err=True,
        )
        raise click.Abort()

    # first fill in the fields that do not depend on other fields
    for key, item in configuration.items():
        if "depends_on" in item:
            continue

        configuration[key]["value"] = prompt()

    for key, item in configuration.items():
        if "depends_on" not in item:
            continue

        if all(
            configuration[field_item["field"]]["value"] == field_item["value"]
            for field_item in item["depends_on"]
        ):
            configuration[key]["value"] = prompt()

    result = connector.create(
        index_name,
        service_type,
        configuration,
        is_native,
        name=name,
        language=index_language,
        from_index=from_index,
    )

    if result["api_key_skipped"]:
        click.echo(
            click.style(
                "Cannot create a connector-specific API key when authenticating to Elasticsearch with an API key. Consider using username/password to authenticate, or create a connector-specific API key through Kibana.",
                fg="yellow",
            )
        )

    if result["api_key_error"]:
        click.echo(click.style(result["api_key_error"], fg="yellow"))

    click.echo(
        "Connector (name: "
        + click.style(index_name, fg="green")
        + ", ID: "
        + click.style(result["id"], fg="green")
        + ", service_type: "
        + click.style(service_type, fg="green")
        + ", api_key: "
        + click.style(result.get("api_key"), fg="green")
        + ") has been created!"
    )

    if not is_native:
        if not update_config:
            return
        else:
            service_config = yaml.safe_load(open(connector_service_config))
            if not service_config:
                service_config = {}

            if "connectors" not in service_config:
                service_config["connectors"] = []

            service_config["connectors"].append(
                {
                    "connector_id": result["id"],
                    "service_type": service_type,
                    "api_key": result.get("api_key"),
                }
            )

            with open(connector_service_config, "w") as f:
                yaml.dump(service_config, f)

            click.echo(f"New connector has been added to {connector_service_config}")


connector.add_command(create)
connector.add_command(list_connectors)

cli.add_command(connector)


# Index group
@click.group(invoke_without_command=True, help="Search indices management")
@click.pass_context
def index(ctx):
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


@click.command(name="list", help="Show all indices")
@click.pass_obj
def list_indices(obj):
    index = Index(config=obj["config"]["elasticsearch"])
    indices = index.list_indices()

    click.echo("")

    if len(indices) == 0:
        click.echo("No indices found")
        return

    click.echo(f"Showing {len(indices)} indices \n")
    table_rows = []
    for index in indices:
        formatted_index = [
            click.style(index, fg="white"),
            click.style(indices[index].get("docs_count", "unknown"), fg="white"),
        ]
        table_rows.append(formatted_index)

    click.echo(tabulate(table_rows, headers=["Index name", "Number of documents"]))


index.add_command(list_indices)


@click.command(help="Remove all documents from the index")
@click.pass_obj
@click.argument("index", nargs=1)
def clean(obj, index):
    index_cli = Index(config=obj["config"]["elasticsearch"])
    click.confirm(
        click.style("Are you sure you want to clean " + index + "?", fg="yellow"),
        abort=True,
    )
    if index_cli.clean(index):
        click.echo(click.style("The index has been cleaned.", fg="green"))
    else:
        click.echo("")
        click.echo(
            click.style(
                "Something went wrong. Please try again later or check your credentials",
                fg="red",
            ),
            err=True,
        )


index.add_command(clean)


@click.command(help="Delete an index")
@click.pass_obj
@click.argument("index", nargs=1)
def delete(obj, index):
    index_cli = Index(config=obj["config"]["elasticsearch"])
    click.confirm(
        click.style("Are you sure you want to delete " + index + "?", fg="yellow"),
        abort=True,
    )
    if index_cli.delete(index):
        click.echo(click.style("The index has been deleted.", fg="green"))
    else:
        click.echo("")
        click.echo(
            click.style(
                "Something went wrong. Please try again later or check your credentials",
                fg="red",
            ),
            err=True,
        )


index.add_command(delete)

cli.add_command(index)


# Job group
@click.group(invoke_without_command=True, help="Sync jobs management")
@click.pass_context
def job(ctx):
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


@click.command(help="Start a sync job.")
@click.pass_obj
@click.option("-i", help="Connector ID", required=True)
@click.option(
    "-t",
    help="Job type",
    type=click.Choice(
        ["full", "incremental", "access_control", "streaming"], case_sensitive=False
    ),
    required=True,
)
@click.option(
    "-o",
    "--format",
    "output_format",
    default="text",
    help="Output format",
    type=click.Choice(["json", "text"]),
)
def start(obj, i, t, output_format):
    job_cli = Job(config=obj["config"]["elasticsearch"])
    job_id = job_cli.start(connector_id=i, job_type=t)

    if job:
        if output_format == "json":
            click.echo(json.dumps({"id": job_id}, indent=4))
        else:
            click.echo(
                "The job " + click.style(job_id, fg="green") + " has been started."
            )
    else:
        click.echo("")
        click.echo(
            click.style(
                "Something went wrong. Please try again later or check your credentials",
                fg="red",
            ),
            err=True,
        )


job.add_command(start)


@click.command(name="list", help="List of jobs sorted by date.")
@click.pass_obj
@click.argument("connector_id", nargs=1)
def list_jobs(obj, connector_id):
    job_cli = Job(config=obj["config"]["elasticsearch"])
    jobs = job_cli.list_jobs(connector_id=connector_id)

    if len(jobs) == 0:
        click.echo("No jobs found")

    click.echo(f"Showing {len(jobs)} jobs \n")
    table_rows = []
    for job in jobs:
        formatted_job = [
            click.style(job.id, fg="green"),
            click.style(job.connector_id, fg="white"),
            click.style(job.index_name, fg="white"),
            click.style(job.status.value, fg="white"),
            click.style(job.job_type.value, fg="white"),
            click.style(job.indexed_document_count, fg="white"),
            click.style(job.indexed_document_volume, fg="white"),
            click.style(job.deleted_document_count, fg="white"),
        ]
        table_rows.append(formatted_job)

    click.echo(
        tabulate(
            table_rows,
            headers=[
                "Job id",
                "Connector id",
                "Index name",
                "Job status",
                "Job type",
                "Documents indexed",
                "Volume documents indexed (MiB)",
                "Documents deleted",
            ],
        )
    )


job.add_command(list_jobs)


@click.command(help="Cancel a job")
@click.pass_obj
@click.argument("job_id")
def cancel(obj, job_id):
    job_cli = Job(config=obj["config"]["elasticsearch"])
    click.confirm(
        click.style("Are you sure you want to cancel jobs?", fg="yellow"), abort=True
    )
    click.echo("Canceling jobs...")
    if job_cli.cancel(job_id=job_id):
        click.echo(click.style("The job has been cancelled", fg="green"))
    else:
        click.echo("")
        click.echo(
            click.style(
                "Something went wrong. Please try again later or check your credentials",
                fg="red",
            ),
            err=True,
        )


job.add_command(cancel)


@click.command(help="Show information about a job", name="view")
@click.pass_obj
@click.argument("job_id")
@click.option(
    "-o",
    "--format",
    "output_format",
    default="text",
    help="Output format",
    type=click.Choice(["json", "text"]),
)
def view_job(obj, job_id, output_format):
    job_cli = Job(config=obj["config"]["elasticsearch"])
    job = job_cli.job(job_id=job_id)
    result = {
        "job_id": job.id,
        "connector_id": job.connector_id,
        "index_name": job.index_name,
        "job_status": job.status.value,
        "job_type": job.job_type.value,
        "documents_indexed": job.indexed_document_count,
        "volume_documents_indexed": job.indexed_document_volume,
        "documents_deleted": job.deleted_document_count,
    }
    if job:
        if output_format == "json":
            click.echo(json.dumps(result, indent=4))
        else:
            click.echo(tabulate(result.items()))
    else:
        click.echo("")
        click.echo(
            click.style(
                "Something went wrong. Please try again later or check your credentials",
                fg="red",
            ),
            err=True,
        )


job.add_command(view_job)

cli.add_command(job)


def main(args=None):
    cli()  # pyright: ignore


if __name__ == "__main__":
    main()
