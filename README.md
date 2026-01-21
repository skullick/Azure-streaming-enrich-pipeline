# Customer Enrichment Pipeline on Azure

This project demonstrates a real-time streaming data enrichment pipeline on Azure. It ingests raw order data, enriches it with static customer reference data, and stores the result for analysis.

## Architecture
The pipeline consists of the following components:

1.  **Input Data Source**: **[Azure Event Hubs](https://azure.microsoft.com/en-us/services/event-hubs/)** ingests raw order data in real-time.
2.  **Enrichment Data Source**: **[Azure SQL Database](https://azure.microsoft.com/en-us/products/azure-sql/database/)** stores static customer information (ID, name, city).
3.  **Data Ingestion**: **[Azure Data Factory](https://azure.microsoft.com/en-us/services/data-factory/)** connects to Azure Blob Storage to copy customer reference data into the Azure SQL Database.
4.  **Stream Processing**: **[Azure Stream Analytics](https://azure.microsoft.com/en-us/services/stream-analytics/)** joins the real-time orders stream from Event Hubs with the reference customer data from SQL Database.
5.  **Output Sink**: **[Azure Cosmos DB](https://azure.microsoft.com/en-us/services/cosmos-db/)** stores the final enriched order information.

## Pre-requisites

-   **Azure Account**: [Sign up for a free account](https://azure.microsoft.com/free/).
-   **Docker**: Required to run the order generator (producer) application.
-   **Azure CLI**: For managing Azure resources.

## Setup and Configuration

### 1. Azure Event Hubs
Create an Event Hubs namespace and an Event Hub (topic) named `orders`. This will receive the JSON order events:
```json
{
    "orderID": "uuid",
    "customerID": 42,
    "amount": 200
}
```

### 2. Azure SQL Database (Reference Data)
Create a logical SQL Server and a single database (e.g., `customers_db`). Create a `Customers` table to store reference data:

```sql
CREATE TABLE Customers (
    cust_id INT PRIMARY KEY,
    cust_name VARCHAR(100),
    city VARCHAR(50)
);
```

### 3. Azure Data Factory (ADF)
*This step replaces manual data loading.*

1.  **Blob Storage**: Upload your `customers.csv` file to a container in Azure Blob Storage.
2.  **Data Factory**: Create an Azure Data Factory instance.
3.  **Pipeline**: Create a pipeline with a **Copy Data** activity.
    *   **Source**: Configure a dataset pointing to your Blob Storage `customers.csv`.
    *   **Sink**: Configure a dataset pointing to your Azure SQL Database `Customers` table.
    *   **Mapping**: Ensure columns are mapped correctly.
    
    ![ADF Pipeline Mapping](Images/ADF_pipeline_mapping_config.png)

4.  **Trigger**: Run the pipeline to populate the SQL database with customer data.

    ![ADF Pipeline Success](Images/ADF_pipeline_success.png)

### 4. Azure Cosmos DB
Create an Azure Cosmos DB account and a container (e.g., `enriched_orders`) to store the output.

### 5. Azure Stream Analytics (ASA)
Create a Stream Analytics Job with the following topology:
*   **Input**: Alias `orders_stream` pointing to your Event Hub.
*   **Reference Input**: Alias `customers_ref` pointing to your SQL Database.
*   **Output**: Alias `cosmos_sink` pointing to your Cosmos DB container.
*   **Query**:
    ```sql
    SELECT
        o.orderID,
        o.amount,
        c.cust_name,
        c.city
    INTO
        cosmos_sink
    FROM
        orders_stream o
    JOIN
        customers_ref c ON o.customerID = c.cust_id
    ```

## Running the Pipeline

### 1. Start the Stream Analytics Job
Start your ASA job from the Azure Portal and wait for it to enter the **Running** state.

### 2. Run the Producer (Docker)
Build and run the local producer to generate synthetic order data.

**Build the image:**
```bash
docker build -t producer-app .
```

**Run the container:**
Replace the values with your Event Hub connection details.
```bash
export EVENTHUBS_CONNECTION_STRING="<your_connection_string>"
export EVENTHUBS_BROKER="<namespace>.servicebus.windows.net:9093"
export EVENTHUBS_TOPIC="orders"

docker run -e EVENTHUBS_CONNECTION_STRING=$EVENTHUBS_CONNECTION_STRING \
           -e EVENTHUBS_BROKER=$EVENTHUBS_BROKER \
           -e EVENTHUBS_TOPIC=$EVENTHUBS_TOPIC \
           producer-app
```

> **Note**: If using Azure Event Hubs **Basic Tier**, Kafka protocol is not supported. Ensure you are using Standard Tier or higher.

You should see data arriving in your Event Hub:

![Event Hub Data](Images/Eventhub_data.png)

### 3. Verify Output
Go to your Azure Cosmos DB Data Explorer. You should see new documents appearing with enriched data (merging order details with customer names and cities).

![Enriched Data in Cosmos DB](Images/CosmosDB_enriched_data.png)
# Azure-streaming-enrich-pipeline
# Azure-streaming-enrich-pipeline
# Azure-streaming-enrich-pipeline
