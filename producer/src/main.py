from datetime import datetime
import json
import logging
import re
import os
import redis


# from utils.redis_client import RedisClient
from confluent_kafka import Producer, KafkaException
from azure.storage.blob import BlobServiceClient
from connector.source_freshdeskv2 import get_freshdesk_tickets


# Configure logger
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

storage_client = BlobServiceClient.from_connection_string(
    ''
)

def get_migration_config() -> dict:
    blob_path = 'poc/migration-configs.json'
    blob_client = storage_client.get_blob_client(container='migrategenie-v2-migrations-data', blob=blob_path)
    download_stream = blob_client.download_blob()
    config_data = download_stream.readall()
    return json.loads(config_data)

def extract_template_components(templatized_str):
    template_regex = r'^\{\{\s*(.+?)\s*\}\}$'
    pattern = re.compile(template_regex)

    match = pattern.match(templatized_str)
    if not match:
        return None

    path = match.group(1)
    components = path.split('.')
    return components


def detemplatize(data, context):
    components = extract_template_components(str(data['value']))

    if components is None:
        return data

    resolved = context
    original_template = str(data['value'])

    for component in components:
        if isinstance(resolved, dict) and component in resolved:
            resolved = resolved[component]
        else:
            # If template can't be resolved, log it and return the original template
            # This helps identify when templates aren't being resolved properly
            if original_template.startswith('{{') and original_template.endswith('}}'):
                logger.warning(
                    f"Template '{original_template}' could not be resolved. Context available: {list(context.keys()) if isinstance(context, dict) else type(context)}"
                )
            resolved = str(data['value'])
            break

    data['value'] = resolved
    return data

def handler(module, method_name, **args) -> dict:
    if method_name == 'get_freshdesk_tickets_v1':
        return get_freshdesk_tickets(**args)
    
def pick_method_args(configs: dict, module_name: str, method_name: str, method_params: list, available_args: dict, source_config: dict) -> dict:
    base_args = {
        'module': module_name,
        'method_name': method_name,
        'sourceHeaders': configs['common']['source']['headers'],
        'targetHeaders': configs['common']['target']['headers'],
    }
    if source_config:
        base_args['sourceConfigUniqueIdentifier'] = source_config.get('uniqueIdentifier', {})
    dynamic_args = {k: available_args[k] for k in method_params if k in available_args}

    final_args = {**base_args, **dynamic_args}

    return final_args


def get_source_root_method_params(source_executor_config: dict, context: dict) -> tuple:
    method_name = source_executor_config.get('methodName', '')
    query_params = [detemplatize(qp, context) for qp in source_executor_config['queryParams']] if 'queryParams' in source_executor_config else []
    headers = source_executor_config.get('headers', [])
    auth_type = source_executor_config.get('authType', '')
    method_params = source_executor_config.get('methodParams', [])

    return method_name, query_params, headers, auth_type, method_params


def delivery_report(err, msg):
    """Callback called once for each message to indicate delivery result."""
    if err is not None:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.info(
            f"Message delivered to {msg.topic()} [{msg.partition()}] with key={msg.key().decode('utf-8')}"
        )

def main() -> None:
    # Read migration configs azure file
    mig_id = '1234'
    migration_config = get_migration_config()

    
    start_time = int(datetime.now().timestamp())

    continue_producing = True

    context = {}

    redis_client = redis.StrictRedis(
        host='redis',
        port=6379
    )

    # Set migration_configs in redis
    redis_client.set(f'{mig_id}:configs', json.dumps(migration_config))

    context[migration_config['source']['name']] = None

    method_name, query_params, headers, auth_type, method_params = get_source_root_method_params(migration_config['source']['sourceExecutor'], context)

    total_processed_count = 0

    conf = {
        "bootstrap.servers": os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    }

    producer = Producer(conf)

    while continue_producing:
        available_args = {
            'queryParams': query_params,
            'headers': headers,
            'authType': auth_type
        }

        args_to_pick = pick_method_args(migration_config, migration_config['sourceModuleName'], method_name, method_params, available_args, migration_config['source'])

        response = handler(**args_to_pick)

        context = { **context, **response['body'] }

        source_data_list = response['body'][migration_config['source']['name']]

        logger.info(f'Page size: {len(source_data_list)} ; Total records count : {migration_config.get("totalRecords", 100)}')

        for source_data in source_data_list:
            context[migration_config['source']['name']] = source_data
            if total_processed_count >= migration_config.get('totalRecords', 100):
                continue_producing = False
                logger.info(f'Done processing! Total count: {total_processed_count}')
                break
            total_processed_count += 1
            message_body = {
                'source_data': source_data
            }

            source_id = (detemplatize(
                    {
                        'value': migration_config['source']['uniqueIdentifier']
                    }, context
                ))['value']

            key = f'{mig_id}:{migration_config["source"]["name"]}:{source_id}'

            redis_client.set(key, json.dumps(message_body))

            value_dict = {
                'migration_id': mig_id,
                'entity_name': migration_config['source']['name'],
                'source_id': source_id
            }

            producer.produce(
                f'migration_{mig_id}_topic1',
                key=key,
                value=json.dumps(value_dict),
                callback=delivery_report
            )

            producer.poll(0)
            producer.flush()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error(f"An error occurred: {e}")

