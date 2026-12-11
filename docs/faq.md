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

_The `Admin` role has everything Starship needs. Custom roles need read access to the Airflow configuration for every Starship request, including loading the Starship UI itself. On top of that, each page needs the permission matching what it reads or writes: for example, migrating connections needs read, create and delete on Connections, and the Env Vars page needs read on both Connections and Variables._

_DAG history migrations need write access to DAG runs, task instances and XComs. On Airflow 3, this includes create on XComs, matching Airflow's own XCom API. On Airflow 2, FAB has no XCom create permission, so Starship checks create on Task Instances instead._

## Features disabled by default

**A Starship page says the feature is disabled. How do I turn it on?**

_By default, Starship only exposes metadata (pools, DAGs, DAG runs, task instances). Every endpoint that can return or take secrets is off until it is switched on by an Airflow configuration option. Airflow roles cannot express "admin only" portably, so only whoever controls the deployment's environment can set these:_

| Option | Environment variable | Endpoint | Page | Why it is off by default |
| --- | --- | --- | --- | --- |
| `[starship] enable_variables` | `AIRFLOW__STARSHIP__ENABLE_VARIABLES=True` | `/api/starship/variables` | Variables | Variable values can hold secrets |
| `[starship] enable_connections` | `AIRFLOW__STARSHIP__ENABLE_CONNECTIONS=True` | `/api/starship/connections` | Connections | Returns connection credentials |
| `[starship] enable_env_vars` | `AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True` | `/api/starship/env_vars` | Env Vars | Returns every environment variable, including the metadata database connection, the Fernet key and `AIRFLOW_CONN_*` credentials |
| `[starship] enable_telescope` | `AIRFLOW__STARSHIP__ENABLE_TELESCOPE=True` | `/api/starship/telescope` | Telescope | The report includes the Airflow configuration without masking sensitive values |
| `[starship] enable_xcom` | `AIRFLOW__STARSHIP__ENABLE_XCOM=True` | `/api/starship/xcom` | (API only) | XCom values can hold secrets returned by tasks |
| `[starship] enable_task_logs` | `AIRFLOW__STARSHIP__ENABLE_TASK_LOGS=True` | `/api/starship/task_log` | (API only) | Task logs can hold secrets printed by tasks |

_While an option is off, every method of its endpoint (read and write) responds `404` with a message naming the environment variable. The option is an extra check on top of the [permissions](#permissions), which still apply._

_The Variables, Connections and Env Vars pages read from both the source and the target Airflow, so set the option on both. The [migration operator](operator.md) writes variables and connections to the target, so the target needs `enable_variables` / `enable_connections`; on Airflow 3 the operator also reads them from the source over HTTP, so the source needs them too. Turn the options off again once the migration is done._

_**Breaking change:** before this, all of these endpoints were always on. If you use the Variables, Connections, Env Vars or Telescope pages, the operator for variables or connections, or call these endpoints directly, set the matching environment variables._

## Airflow 3 support

**Is Airflow 3 supported?**

_Yes, Airflow 3 is supported by Starship since version 2.7.0._

_The Starship UI on Airflow 3 needs Airflow 3.1.1 or later. The UI's files are only served to signed-in users with access to Starship, and Airflow 3.0.x and 3.1.0 do not accept the browser's session for them, so the page does not load there._

## Migrate to Airflow 3

**Can I use Starship to migrate from Airflow 2 to Airflow 3?**

_No, Starship should only be used for migrating between two instances of Airflow running the same Airflow and Starship version._
