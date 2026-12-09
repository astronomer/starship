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

## Env Vars is disabled by default

**The Env Vars page says the feature is disabled. How do I turn it on?**

_The endpoint returns every environment variable, including the metadata database connection, the Fernet key, and `AIRFLOW_CONN_*` credentials._

_Set `AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True` on both the source and the target Airflow. Callers still need the [permissions](#permissions) to read Connections and Variables. While the option is off, the endpoint returns `404` with a message naming the environment variable. Turn it off again once the migration is done._

## Airflow 3 support

**Is Airflow 3 supported?**

_Yes, Airflow 3 is supported by Starship since version 2.7.0._

_The Starship UI on Airflow 3 needs Airflow 3.1.1 or later. The UI's files are only served to signed-in users with access to Starship, and Airflow 3.0.x and 3.1.0 do not accept the browser's session for them, so the page does not load there._

## Migrate to Airflow 3

**Can I use Starship to migrate from Airflow 2 to Airflow 3?**

_No, Starship should only be used for migrating between two instances of Airflow running the same Airflow and Starship version._
