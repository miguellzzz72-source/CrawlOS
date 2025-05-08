from crawlos.cli._template_init import get_templates_directory
from crawlos.cli.cli import _resolve_project_name_and_template


def test_resolve_project_name_and_template() -> None:
    git_templates = ["crawlos-toolbox", "crawlos-app-starter", "crawlos-cron-starter"]
    templates_dir = get_templates_directory()

    # crawlos init my-app -t crawlos-toolbox
    project_name, template = _resolve_project_name_and_template(
        project_name="my-app",
        template="crawlos-toolbox",
        config=False,
        git_templates=git_templates,
        templates_dir=templates_dir,
    )
    assert project_name == "my-app"
    assert template == "crawlos-toolbox"

    # crawlos init -t crawlos-toolbox
    project_name, template = _resolve_project_name_and_template(
        project_name=None,
        template="crawlos-toolbox",
        config=False,
        git_templates=git_templates,
        templates_dir=templates_dir,
    )
    assert project_name == "crawlos-toolbox"
    assert template == "crawlos-toolbox"
