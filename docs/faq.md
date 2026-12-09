# FAQ

## Airflow 1

**I'm on Airflow 1, can I use Starship?**

_No, Starship is only compatible with Airflow 2.x and above, see [Compatibility](../#compatability)._

## Test connections

**I'm on Airflow>=2.7 and can't test connections.**

_You must have `AIRFLOW__CORE__TEST_CONNECTION` set. See [release notes](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html#disable-default-allowing-the-testing-of-connections-in-ui-api-and-cli-32052)._

## Missing menu item in Google Cloud Composer

**I'm using Google Cloud Composer 2.x and Airflow 2.x and do not see the `Astronomer` menu and/or the Starship Airflow Plugin?**

_Run the following commands to ensure you are a privileged user._

```sh
gcloud config set project <PROJECT_NAME>
gcloud composer environments run <ENVIRONMENT_NAME> --location <LOCATION> users add-role -- -e <USER_EMAIL> -r Admin
```

## Permissions

**Which permissions does a user need to use Starship?**

_The `Admin` role has everything Starship needs. Custom roles need read access to the Airflow configuration for every Starship request. On top of that, each page needs the permission matching what it reads or writes: for example, migrating connections needs read, create and delete on Connections, and the Env Vars page needs read on both Connections and Variables._

_DAG history migrations need write access to DAG runs, task instances and XComs. On Airflow 3, this includes create on XComs, matching Airflow's own XCom API. On Airflow 2, FAB has no XCom create permission, so Starship checks create on Task Instances instead._

## Telescope and Env Vars pages are disabled

**The Telescope or Env Vars page says the feature is disabled. How do I turn it on?**

_Both pages are off by default, because the endpoints behind them return secrets:_

- _`/api/starship/env_vars` (Env Vars page) returns every environment variable of the webserver / API server, including the metadata database connection, the Fernet key and `AIRFLOW_CONN_*` credentials._
- _`/api/starship/telescope` (Telescope page) runs the Telescope report, which includes the Airflow configuration without masking sensitive values, such as the metadata database connection and secret keys._

_Airflow roles cannot express "admin only" portably, so each endpoint is switched on by an Airflow configuration option that only whoever controls the deployment's environment can set:_

| Option | Environment variable | Endpoint |
| --- | --- | --- |
| `[starship] enable_env_vars` | `AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True` | `/api/starship/env_vars` |
| `[starship] enable_telescope` | `AIRFLOW__STARSHIP__ENABLE_TELESCOPE=True` | `/api/starship/telescope` |

_While an option is off, its endpoint responds `404` with a message naming the environment variable. The option is an extra check on top of the [permissions](#permissions): users still need read on Connections and Variables for `/env_vars`, and read on the Airflow configuration for `/telescope`. For the Env Vars page, set `AIRFLOW__STARSHIP__ENABLE_ENV_VARS` on both the source and the target Airflow, since the page reads environment variables from both. Turn the options off again once the migration is done._

_**Breaking change:** before this, both endpoints were always on. If you rely on the Env Vars or Telescope pages, or call these endpoints directly, set the matching environment variable._

## Airflow 3 support

**Is Airflow 3 supported?**

_Yes, Airflow 3 is supported by Starship since version 2.7.0._

## Migrate to Airflow 3

**Can I use Starship to migrate from Airflow 2 to Airflow 3?**

_No, Starship should only be used for migrating between two instances of Airflow running the same Airflow and Starship version._
