from datetime import datetime, timedelta
from airflow import DAG
import requests
import pandas as pd
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

def get_google_books_data(ti):
    books = []
    url = "https://www.googleapis.com/books/v1/volumes?q=data engineering"
    response = requests.get(url)
    if response.status_code == 200:
        API_Data = response.json()
        items = API_Data.get('items', [])
        for item in items:
            book_title = item.get("volumeInfo").get('title')
            author = item.get("volumeInfo").get("authors")
            if (item.get("saleInfo").get("saleability") == 'FOR_SALE'):
                price = item.get("saleInfo").get("listPrice").get('amount')
            else:
                price = 0
            description = item.get("volumeInfo").get("description")
            books.append({
                "Title": book_title,
                "Author": author,
                "Price": price,
                "Description": description,
            })
            print(books)
    else:
        print("Failed to retrieve the page")
        print(response)

    df = pd.DataFrame(books)

    # Remove duplicates based on 'Title' column
    df.drop_duplicates(subset="Title", inplace=True)

    # Push the DataFrame to XCom
    ti.xcom_push(key='book_data', value=df.to_dict('records'))

# 3) create and store data in table on postgres (load)

def insert_book_data_into_postgres(ti):
    book_data = ti.xcom_pull(key='book_data', task_ids='fetch_book_data')
    if not book_data:
        raise ValueError("No book data found")

    postgres_hook = PostgresHook(postgres_conn_id='books_connection2')
    insert_query = """
    INSERT INTO books_data (title, authors, price, description)
    VALUES (%s, %s, %s, %s)
    """
    for book in book_data:
        postgres_hook.run(insert_query, parameters=(book['Title'], book['Author'], book['Price'], book['Description']))


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 6, 20),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'fetch_and_store_google_books',
    default_args = default_args,
    description='A simple DAG to fetch book data from google books and store it in Postgres',
    schedule=timedelta(days=1),
)

fetch_book_data_task = PythonOperator(
    task_id='fetch_book_data',
    python_callable=get_google_books_data,
    # op_args=[50],  # Number of books to fetch
    dag=dag,
)

create_table_task = SQLExecuteQueryOperator(
    task_id='create_table',
    conn_id='books_connection2',
    sql="""
    CREATE TABLE IF NOT EXISTS books_data (
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        authors TEXT,
        price TEXT,
        description TEXT
    );
    """,
    dag=dag,
)

insert_book_data_task = PythonOperator(
    task_id='insert_book_data',
    python_callable=insert_book_data_into_postgres,
    dag=dag,
)

#dependencies

fetch_book_data_task >> create_table_task >> insert_book_data_task