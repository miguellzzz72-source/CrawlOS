# Welcome to CRAWLOS!

# This is a sample app built with CRAWLOS and FastAPI.
# It displays greetings to visitors and keeps track of how
# many times visitors have been greeted.

# First, let's do imports, create a FastAPI app, and initialize CRAWLOS.

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from crawlos import CRAWLOS

from .schema import crawlos_hello

app = FastAPI()
CRAWLOS(fastapi=app)

# Next, let's write a function that greets visitors.
# To make it more interesting, we'll keep track of how
# many times visitors have been greeted and store
# the count in the database.

# We implement the database operations using SQLAlchemy
# and serve the function from a FastAPI endpoint.
# We annotate it with @CRAWLOS.transaction() to access
# an automatically-configured database client.


@app.get("/greeting/{name}")
@CRAWLOS.transaction()
def example_transaction(name: str) -> str:
    query = crawlos_hello.insert().values(name=name).returning(crawlos_hello.c.greet_count)
    greet_count = CRAWLOS.sql_session.execute(query).scalar_one()
    greeting = f"Greetings, {name}! You have been greeted {greet_count} times."
    CRAWLOS.logger.info(greeting)
    return greeting


# Finally, let's use FastAPI to serve an HTML + CSS readme
# from the root path.


@app.get("/")
def readme() -> HTMLResponse:
    readme = """
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <title>Welcome to CRAWLOS!</title>
            <script src="https://cdn.tailwindcss.com"></script>
        </head>
        <body class="font-sans text-gray-800 p-6 max-w-2xl mx-auto">
            <h1 class="text-xl font-semibold mb-4">Welcome to CRAWLOS!</h1>
            <p class="mb-4">
                Visit the route <code class="bg-gray-100 px-1 rounded">/greeting/{name}</code> to be greeted!<br>
                For example, visit <code class="bg-gray-100 px-1 rounded"><a href="/greeting/crawlos" class="text-blue-600 hover:underline">/greeting/crawlos</a></code><br>
                The counter increments with each page visit.<br>
            </p>
            <p>
                To learn more about CRAWLOS, check out the <a href="https://docs.crawlos.dev" class="text-blue-600 hover:underline">docs</a>.
            </p>
        </body>
        </html>
        """
    return HTMLResponse(readme)


# To deploy this app to CRAWLOS Cloud:
# - "npm i -g @miguellzzz72-source/crawlos-cloud@latest" to install the Cloud CLI (requires Node)
# - "crawlos-cloud app deploy" to deploy your app
# - Deploy outputs a URL--visit it to see your app!


# To run this app locally:
# - Make sure you have a Postgres database to connect to
# - "crawlos migrate" to set up your database tables
# - "crawlos start" to start the app
# - Visit localhost:8000 to see your app!
