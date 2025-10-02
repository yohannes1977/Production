from airflow import DAG

from datetime import datetime,timedelta
from airflow.providers.http.sensors.http import HttpSensor
import json
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
import pandas as pd


def kelvin_to_franite(temp_in_kelvin):
    temp_in_faranite=(temp_in_kelvin-273.15)*(9/5) + 32
    return temp_in_faranite

def transform_load_data(task_instance):
    data=task_instance.xcom_pull(task_ids="extract_weather_data")
    city=data["name"]
    weather_describtion=data["weather"][0]['description']
    temp_faranite=kelvin_to_franite(data["main"]["temp"])
    feels_like_faranite=kelvin_to_franite(data["main"]["feels_like"])
    min_temrature_faranite=kelvin_to_franite(data["main"]["temp_min"])
    max_temprature_farnite=kelvin_to_franite(data["main"]["temp_max"])
    presure=data["main"]["presure"]
    humudity=data["main"]["humudity"]
    wind_speed=data["main"]["speed"]
    time_of_record=datetime.utcfromtimestamp(data['dt']+data['timezone'])
    sunrise_time=datetime.utcfromtimestamp(data['sys']['sunrise']+data['timezone'])
    sunset_time=datetime.utcfromtimestamp(data['sys']['sunset']+data['timezone'])


    transformed_data={"city":city,
                      "description":weather_describtion,
                      "Temprature(F)":temp_faranite,
                      "feels_like(F)":feels_like_faranite,
                      "Min_Temprature (F)":min_temrature_faranite,
                      "Max_Temrature (F)":max_temprature_farnite,
                      "Presure":presure,
                      "Humudity":humudity,
                      "Wind_speed":wind_speed,
                      "Time_of_Record":time_of_record,
                      "Sun rise (Local time)":sunrise_time,
                      "Sun set (Local time)":sunset_time
         
    }
    tranformed_data_list=[transformed_data]
    df_data=pd.DataFrame(tranformed_data_list)

    now=datetime.now()
    dt_string=now.strftime("%d/%m/%Y, %H:%M:%S")
    dt_string='current_weather_data_washington_'+dt_string
    df_data.to_csv(f"C:/Users/kebed/OneDrive/Desktop/Material/{dt_string}.csv",index=False)


default_args={
           'owner':'yohannes',
           'depends_on_past':False,
           'start_date':datetime(2023,1,8),
           'email':['ymengesha77@gmail.com'],
           'email_on_failure':False,
           'email_on_retry':False,
           'retry_delsy':timedelta(minutes=2)

            }

with DAG('weather_dag',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:
    


    is_weather_api_ready=HttpSensor(
        task_id='is_weather_api_ready',
        http_conn_id='weathe_map_api',
        endpoint='/data/2.5/weather?q=Washington&appid=95b29730ad9fc9c9b86f0ed419b6ac68'
    )

    extract_weather_data=SimpleHttpOperator(
        task_id='extract_weather_data',
        http_conn_id='weathe_map_api',
        endpoint='/data/2.5/weather?q=Washington&appid=95b29730ad9fc9c9b86f0ed419b6ac68',
        method='GET',
        response_filter=lambda response: json.loads(response.text),
        log_response=True

    )

    
    is_weather_api_ready>>extract_weather_data
