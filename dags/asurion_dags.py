from airflow.decorators import dag
from datetime import datetime, timedelta
from pathlib import Path
from dbt_airflow.core.config import DbtAirflowConfig, DbtProfileConfig, DbtProjectConfig
from dbt_airflow.core.task_group import DbtTaskGroup
from dbt_airflow.operators.execution import ExecutionOperator

profile_config_prod = DbtProfileConfig(
    profiles_path=Path('/opt/airflow/dbt'),
    target='prod',
)

profile_config_uat = DbtProfileConfig(
    profiles_path=Path('/opt/airflow/dbt'),
    target='uat',
)

profile_config_new_prod = DbtProfileConfig(
    profiles_path=Path('/opt/airflow/dbt'),
    target='new_prod',
)

profile_config_sk_prod = DbtProfileConfig(
    profiles_path=Path('/opt/airflow/dbt'),
    target='sk_prod',
)

def create_dag(dag_id, include_tags, profile_config, schedule_interval:str = "@daily", dag_tags=['asurion']):
    @dag(
        schedule_interval=schedule_interval,
        start_date=datetime(2023, 1, 1),
        catchup=False,
        dag_id=dag_id,
        default_args={"retries": 2, "execution_timeout": timedelta(hours=10), "owner":"ThoughtWire Corp", 'email':'amir.rahimizadeh@thoughtwire.com'},
        tags=dag_tags

    )
    def dbt_dag():
        task = DbtTaskGroup(
            group_id=dag_id,
            dbt_project_config=DbtProjectConfig(
                project_path=Path('/opt/airflow/dbt/'),
                manifest_path=Path('/opt/airflow/dbt/target/manifest.json'),
            ),
            dbt_airflow_config=DbtAirflowConfig(
                execution_operator=ExecutionOperator.BASH,
                include_tags=include_tags,
            ),
            dbt_profile_config=profile_config,
        )
        return task
    
    return dbt_dag()

# Define all asurion DAGs
asurion_alerton = create_dag("asurion_alerton", ['alerton'], profile_config_new_prod, "0 0 * * *")
asurion_alerton_monthly = create_dag("asurion_alerton_monthly", ['alerton_monthly'], profile_config_new_prod, "0 0 1 * *")
asurion_eaton = create_dag("asurion_eaton", ['eaton', 'zones'], profile_config_new_prod, "0 1 * * *")
asurion_lutron = create_dag("asurion_lutron", ['lutron'], profile_config_new_prod, "0 0 * * *")
asurion_lutron_monthly = create_dag("asurion_lutron_monthly", ['lutron'], profile_config_new_prod, "0 0 1 * *")
asurion_workorder = create_dag("asurion_workorder", ['myfacilities'], profile_config_new_prod, "0 0 * * *")
asurion_splan = create_dag("asurion_splan", ['splan'], profile_config_new_prod, "0 0 * * *")
asurion_chargepoint = create_dag("asurion_chargepoint", ['chargepoint'], profile_config_new_prod, "0 0 * * *")
asurion_alerts = create_dag("asurion_alerts", ['alerts', 'zones'], profile_config_new_prod, "0 0 * * *")
asurion_msgraph = create_dag("asurion_msgraph", ['msgraph'], profile_config_new_prod, "0 0 * * *")
asurion_vergesense = create_dag("asurion_vergesense", ['vergesense', 'zones'], profile_config_new_prod, "0 2 * * *")
asurion_vergesense_uat = create_dag("asurion_vergesense_uat", ['vergesense_uat', 'zones'], profile_config_uat, "0 3 * * *")
asurion_lockers = create_dag("asurion_lockers", ['deliveries', 'luxerone'], profile_config_new_prod, "0 0 * * *")
asurion_pickedup = create_dag("asurion_pickedup", ['deliveries'], profile_config_new_prod, "0 0 * * *", dag_tags=['asurion', 'deliveries'])
asurion_indect = create_dag("asurion_indect", ['indect'], profile_config_new_prod, "0 0 * * *")
asurion_lenel = create_dag("asurion_lenel", ['lenel_global', 'lenel_gulch', 'desk_assignment'], profile_config_new_prod, "0 4 * * *")
asurion_room_release = create_dag("asurion_room_release", ['room-release'], profile_config_new_prod, "0 0 * * *")

# Define all SickKids DAGs with sickkids tag

sk_comfort = create_dag("sk_space_comfort", ['sk_comfort'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_space = create_dag("sk_space_optimization", ['sk_space'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_alerts = create_dag("sk_alerts", ['sk_alerts'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_energy = create_dag("sk_energy", ['sk_energy'], profile_config_sk_prod, "0 8 * * *", dag_tags=['sickkids'])
sk_faults = create_dag("sk_fault_detection", ['sk_faults'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_reservations = create_dag("sk_reservation", ['sk_reservations'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_space_opp = create_dag("sk_space_opp", ['sk_opp_rooms'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_system_health = create_dag("sk_system_health", ['sk_system_health'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_utilities = create_dag("sk_utilities", ['sk_utilities'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_weather = create_dag("sk_weather_sk", ['sk_weather'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_workorders = create_dag("sk_workorders", ['sk_workorders'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
sk_zones = create_dag("sk_zone_info", ['sk_zones'], profile_config_sk_prod, "0 10 * * *", dag_tags=['sickkids'])
