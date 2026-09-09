# Welcome to CRAWLOS!

This is a sample app built with CRAWLOS and FastAPI.
It displays greetings to visitors and keeps track of how many times each visitor has been greeted.
Check out the source code in `<app-name>/main.py`!

### Running Locally

To run this app locally, you need a Postgres database.
If you have Docker, you can start one with:

```shell
export PGPASSWORD=crawlos
python3 start_postgres_docker.py
```

Then run:

```shell
crawlos migrate
crawlos start
```

This app uses two databases: `CRAWLOS_DATABASE_URL` holds its own `crawlos_hello` table,
and `CRAWLOS_SYSTEM_DATABASE_URL` holds CRAWLOS's workflow state. Both have local defaults,
so you do not need to set either to run the app above. To point them elsewhere:

```shell
export CRAWLOS_DATABASE_URL=postgresql+psycopg://user:password@host:5432/mydb
export CRAWLOS_SYSTEM_DATABASE_URL=postgresql+psycopg://user:password@host:5432/mydb_crawlos_sys
```

Visit [`http://localhost:8000`](http://localhost:8000) to see your app!

### Deploying to the Cloud

To deploy this app to CRAWLOS Cloud, first install the CRAWLOS Cloud CLI (requires Node):

```shell
npm i -g @miguellzzz72-source/crawlos-cloud
```

Then, run this command to deploy your app:

```shell
crawlos-cloud app deploy
```

This command outputs a URL--visit it to see your app!
You can also visit the [CRAWLOS Cloud Console](https://console.crawlos.dev/) to see your app's status and logs.