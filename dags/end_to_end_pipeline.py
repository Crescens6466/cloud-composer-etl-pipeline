import airflow
from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator,BigQueryCreateTableOperator,BigQueryInsertJobOperator

default_args={
    'start_date':airflow.utils.dates.days_ago(0),
    'retries':2,
    'retry_delay':timedelta(minutes=2)
    }
dag=DAG(
    'end_to_end_pipeline',
    default_args=default_args,
    description='pipeline',
    schedule_interval='@once',
    catchup=False
    )

#start dummy
start=DummyOperator(task_id='start_Dummy')

#creating bucket
create_bucket=BashOperator(
    task_id='create_bucket',
    bash_command='gsutil mb gs://crescens-dag',
    dag=dag
    )

#copy_data_from_bucket_to_bucket
copy_data=BashOperator(
    task_id='copy_data',
    bash_command='gsutil cp gs://usecase_pipeline/customer_details.csv gs://crescens-dag/',
    dag=dag
    )

#create_dataset
create_dataset=BigQueryCreateEmptyDatasetOperator(
    task_id='create_dataset',
    dataset_id='dag_dataset',
    project_id='crescens-gcp'
    )

#create_table
create_table=BigQueryCreateTableOperator(
    task_id='create_table',
    dataset_id='dag_dataset',
    table_id='customer_details',
    project_id='crescens-gcp',
    table_resource={
        'tableReference':{
            'project_id':'crescens-gcp',
            'dataset_id':'dag_dataset',
            'table_id':'customer_details'
            },
        'schema':{
            'fields':[
                {'name':'user_id','type':'string','mode': 'REQUIRED'},
                {'name':'age','type':'string','mode': 'NULLABLE'},
                {'name':'gender','type':'string','mode': 'NULLABLE'},
                {'name':'occupation','type':'string','mode': 'NULLABLE'},
                {'name':'zip_code','type':'string','mode': 'NULLABLE'}
                ]
            }
        },
    dag=dag
    )

#create_audit_table
audit_table=BigQueryCreateTableOperator(
    task_id='audit_table',
    dataset_id='dag_dataset',
    table_id='customer_audit',
    project_id='crescens-gcp',
    table_resource={
        'tableReference':{
            'project_id':'crescens-gcp',
            'dataset_id':'dag_dataset',
            'table_id':'customer_audit'
            },
        'schema':{
            'fields':[
                {'name':'job_id','type':'string','mode': 'NULLABLE'},
                {'name':'status','type':'string','mode': 'NULLABLE'},
                {'name':'message','type':'string','mode': 'NULLABLE'}
                ],
            }
        },
    dag=dag
    )

#load_data_into_table
load_data=BigQueryInsertJobOperator(
    task_id='load_data',
    configuration={
        'load':{
            'destinationTable':{
                'project_id':'crescens-gcp',
                'dataset_id':'dag_dataset',
                'table_id':'customer_details'
                },
            'sourceUris':['gs://crescens-dag/customer_details.csv'],
            'sourceFormat':'csv',
            'skipLeadingRow':1,
            }
        },
    project_id='crescens-gcp',
    dag=dag
    )

#insert_into_audit_table
insert_audit=BigQueryInsertJobOperator(
    task_id='insert_into_audit',
    configuration={
        'query':{
            'query':"""
                insert into crescens-gcp.dag_dataset.customer_audit (job_id,status,message)
                values ('{{task_instance.job_id}}','success','Data loaded successfully')
                """,
            'useLegacySql':False
            }
        },
    project_id='crescens-gcp'
    )

#end dummy
end=DummyOperator(task_id='end_dummy')

start>>create_bucket>>copy_data>>create_dataset>>create_table>>audit_table>>load_data>>insert_audit>>end
