from http import HTTPStatus
import json
import logging
import re
import os
import redis
import time

from datetime import datetime

from azure.storage.blob import BlobServiceClient
from confluent_kafka import Consumer, Producer, KafkaException, Message

from connector.source_freshdeskv2 import get_freshdesk_conversations
from connector.freshservicev2 import create_freshservice_conversation, create_freshservice_ticket

# Configure logger to write to stdout
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

storage_client = BlobServiceClient.from_connection_string(
    ''
)

redis_client = redis.StrictRedis(
        host=os.getenv('REDIS_HOST', 'localhost'),
        port=6379
    )

def get_source_root_method_params(source_executor_config: dict, context: dict) -> tuple:
    method_name = source_executor_config.get('methodName', '')
    query_params = [detemplatize(qp, context) for qp in source_executor_config['queryParams']] if 'queryParams' in source_executor_config else []
    headers = source_executor_config.get('headers', [])
    auth_type = source_executor_config.get('authType', '')
    method_params = source_executor_config.get('methodParams', [])

    return method_name, query_params, headers, auth_type, method_params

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

def type_cast(value, field_type):
    if value is None:
        return None

    try:
        if field_type == "string":
            # if isinstance(value, str):
            return str(value)

        elif field_type == 'number':
            if isinstance(value, (int, float)):
                return value
            return float(value) if '.' in str(value) else int(value)

        elif field_type == 'boolean':
            if isinstance(value, bool):
                return value
            return str(value).lower() in ['true', '1', 'yes']

        elif field_type == 'datetime':
            if isinstance(value, datetime):
                return value.isoformat()
            if isinstance(value, str):
                return datetime.fromisoformat(value).isoformat()
            return datetime.fromtimestamp(value).isoformat()

        elif field_type == 'array':
            if isinstance(value, list):
                return value
            elif isinstance(value, str):
                return [v.strip() for v in value.split(',')]
            return [value]

    except Exception:
        # Return original if casting fails
        return value

    return value


def canonical_str(value):
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True)
    elif isinstance(value, list):
        return json.dumps(sorted(value))
    else:
        return str(value)

def build_request_body(source_data, field_mappings):
    request_body = {}

    def get_source_value(source_data, source_key, mapping):
        if mapping.get('isCustomField'):
            custom_field_key = mapping.get('customFieldKey')
            if custom_field_key and custom_field_key in source_data:
                value = source_data.get(custom_field_key, {}).get(source_key)
                if value is not None:
                    return value
            if source_key and source_key in source_data:
                return source_data.get(source_key)
            return None
        
        # Handle nested field access using dot notation 
        if source_key and '.' in source_key:
            keys = source_key.split('.')
            value = source_data
            for key in keys:
                if isinstance(value, dict) and key in value:
                    value = value[key]
                else:
                    return None
            return value
        
        return source_data.get(source_key)

    def map_value_with_override(source_value, mapping):
        source_str = canonical_str(source_value)
        for override in mapping.get('override', []):
            if canonical_str(override['sourcevalue']) == source_str:
                return override['targetvalue']
        return mapping.get('default')

    def apply_default_if_empty(value, mapping):
        """Apply default value if source value is None, empty string, or whitespace only"""
        if (value is None or (isinstance(value, str) and value.strip() == '')) and mapping.get('sourcefield'): #and mapping.get('required') == True:
            return mapping.get('default') or mapping.get('value')
        return value

    for mapping in field_mappings:
        if mapping.get('skip'):
            continue

        target_key = mapping['targetfield']
        source_key = mapping.get('sourcefield')
        mapping_type = mapping.get('mappingType')
        value = None

        if mapping.get('isCustomField'):
            # Custom Field Logic
            if mapping.get('combinedFields'):
                combined_values = []
                for field_name in mapping['combinedFields']:
                    field_value = None
                    if mapping.get('customFieldKey') and mapping['customFieldKey'] in source_data:
                        field_value = source_data.get(mapping['customFieldKey'], {}).get(field_name)
                    if field_value is None:
                        field_value = source_data.get(field_name)
                    combined_values.append(str(field_value) if field_value is not None else "")

                value = "|".join([v for v in combined_values if v != ""])  # Remove empty strings
            else:
                # Standard custom field value logic
                if mapping_type == 'static':
                    value = mapping.get('default')
                elif mapping_type == 'valueMapped' and mapping.get('override'):
                    source_value = get_source_value(source_data, source_key, mapping)
                    value = map_value_with_override(source_value, mapping)
                else:
                    value = get_source_value(source_data, source_key, mapping)
                    
            if value is None or (isinstance(value, str) and value.strip() == ''):
                value = apply_default_if_empty(value, mapping)
                
            value = type_cast(value, mapping.get('type'))
            custom_key = mapping['customFieldKey']
            request_body.setdefault(custom_key, {})[target_key] = value

        else:
            #Normal Logic 
            if mapping_type == 'static':
                value = mapping.get('default')
            elif mapping_type == 'valueMapped' and mapping.get('override'):
                source_value = get_source_value(source_data, source_key, mapping)
                value = map_value_with_override(source_value, mapping)
            else:
                value = get_source_value(source_data, source_key, mapping)      
            if value is None or (isinstance(value, str) and value.strip() == ''):
                value = apply_default_if_empty(value, mapping)
                
            value = type_cast(value, mapping.get('type'))        
            request_body[target_key] = value
    return request_body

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
    if method_name == 'create_freshservice_ticket':
        return create_freshservice_ticket(**args)
        # return {"status_code": 201, "body": {"ticket": {"planned_start_date": None, "planned_end_date": None, "planned_effort": None, "subject": "Login issue on the dashboard", "group_id": None, "department_id": None, "category": None, "sub_category": None, "item_category": None, "requester_id": 24003604491, "responder_id": None, "due_by": "2025-09-25T23:19:41Z", "fr_escalated": False, "spam": False, "email_config_id": None, "fwd_emails": [], "reply_cc_emails": [], "cc_emails": [], "is_escalated": False, "fr_due_by": "2025-09-25T15:19:40Z", "id": 46996, "priority": 3, "status": 3, "source": 3, "created_at": "2025-09-25T11:19:40Z", "updated_at": "2025-09-25T11:19:40Z", "workspace_id": 2, "requested_for_id": 24003604491, "to_emails": None, "type": "Incident", "description": "<div>Not given.</div>", "description_text": "Not given.", "custom_fields": {"issue_type": None, "major_incident_type": None, "merged": None, "request_type": None, "src_ticket": None, "test_dropdown": None, "test_old_check": None, "test_old_date": None, "test_old_dropdown": None, "employee_id": None, "test_old_text": None, "business_impact": None, "impacted_locations": None, "no_of_customers_impacted": None, "ticket_id": None, "test": None, "nmcid": None, "phone_number": None, "source_ticket_id": "13694", "singe_line_text": None, "test_old_para": None, "test_new_text": None, "test_new_para": None, "this_field": None, "lf_employee_manager": None, "test_new_dropdown": None, "test_new_date": None, "initial_assigned_date": None}, "tags": ["testpockafka-220925-1"], "tasks_dependency_type": 0, "resolution_notes": None, "resolution_notes_html": None, "attachments": []}}, "headers": [{"key": "domainUrl", "req": False, "value": "saasgenie", "description": ""}, {"key": "instance_url", "req": False, "value": "https://saasgenie.freshservice.com/", "description": ""}, {"key": "apikey", "req": False, "value": "eFd5Yo25bCCUxxQW826", "description": ""}, {"key": "workspace_id", "req": False, "value": 2, "description": ""}]}
    if method_name == 'get_freshdesk_conversations_v1':
        return get_freshdesk_conversations(**args)
    if method_name == 'create_freshservice_conversations':
        return create_freshservice_conversation(**args)
def pick_method_args(common_source_headers: dict, common_target_headers: dict, module_name: str, method_name: str, method_params: list, available_args: dict) -> dict:
    base_args = {
        'module': module_name,
        'method_name': method_name,
        'sourceHeaders': common_source_headers,
        'targetHeaders': common_target_headers,
    }
    dynamic_args = {**available_args}

    final_args = {**base_args, **dynamic_args}

    return final_args

def get_target_method_params(target_config: dict, context: dict) -> tuple:
    method_name = target_config.get('methodName', '')
    query_params = [detemplatize(qp, context) for qp in target_config['queryParams']] if 'queryParams' in target_config else []
    headers = target_config.get('headers', [])
    auth_type = target_config.get('authType', '')
    method_params = target_config.get('methodParams', [])

    return method_name, query_params, headers, auth_type, method_params


def get_by_path(node, type, path):
    for idx in path:
        dependents = node.get(f'dependent{"Sources" if type == "source" else "Targets"}', [])
        node = dependents[idx]
    return node

    
def find_source_path(source, sourceKey):
    def dfs(node, path):
        if node.get('name') == sourceKey:
            return path
        for idx, child in enumerate(node.get('dependentSources', [])):
            result = dfs(child, path + [idx])
            if result is not None:
                return result

    return dfs(source, [])

def get_required_config(configs: dict, sourceKey: str, type: str) -> dict:
    source = configs['source']
    target = configs['target']
    path = find_source_path(source, sourceKey)
    if type == 'source':
        if path is None:
            return source
        # Assuming the path is always valid and leads to a source
        return get_by_path(source, 'source', path)
    else:
        if path is None:
            return target
        # Assuming the path is always valid and leads to a target
        return get_by_path(target, 'target', path)


def delivery_report(err, msg):
    """Callback called once for each message to indicate delivery result."""
    if err is not None:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.info(
            f"Message delivered to {msg.topic()} [{msg.partition()}] with key={msg.key().decode('utf-8')}"
        )

def push_child_entities(migration_id: str, parent_key: str, context: dict, source_config: dict, common_source_headers: dict, common_target_headers: dict) -> None:
    if 'dependentSources' in source_config and len(source_config['dependentSources']) > 0:
        logger.info(f"Pushing child entities for source: {source_config['name']}")

        for dependent_source in source_config['dependentSources']:
            method_name, query_params, headers, auth_type, method_params = get_source_root_method_params(dependent_source['sourceExecutor'], context['source'])

            available_args = {
                'queryParams': query_params,
                'headers': headers,
                'authType': auth_type
            }

            args_to_pick = pick_method_args(common_source_headers, common_target_headers,'', method_name, method_params, available_args)

            response = handler(**args_to_pick)

            source_data_list = response['body'][dependent_source['name']]
            
            for source_data in source_data_list:
                context[dependent_source['name']] = source_data
                message_body = {
                    'source_data': source_data,
                    'context': context
                }

                source_id = (detemplatize(
                        {
                            'value': dependent_source['uniqueIdentifier']
                        }, context
                    ))['value']

                key = f'{parent_key}:{dependent_source["name"]}:{source_id}'

                redis_client.set(key, json.dumps(message_body))

                value_dict = {
                    'migration_id': migration_id,
                    'entity_name': dependent_source['name'],
                    'source_id': source_id
                }
                conf = {
                    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
                }

                producer = Producer(conf)

                producer.produce(
                    f'migration_{migration_id}_topic1',
                    key=key,
                    value=json.dumps(value_dict),
                    callback=delivery_report
                )

                producer.poll(0)
                producer.flush()

def set_record_status(msg_key: str, is_success: bool, result: dict, source_id: str, target_name: str, unique_identifier: str, record_process_start_time: str, record_process_end_time: str) -> None:
    status_key = f'{msg_key}:status'
    context_to_pass = {
        target_name: { **result['body'] }
    }
    target_id = detemplatize(
        {
            'value': unique_identifier
        }, context_to_pass
    )['value']
    logger.info(f'Setting status for record (source_id: {source_id} ; target_id: {target_id}) to {"SUCCESS" if is_success else "FAILED"}')
    redis_client.set(status_key, json.dumps({
        'source_id': str(source_id) if source_id is not None else source_id,
        'target_id': str(target_id) if target_id is not None else target_id,
        'start_time': record_process_start_time,
        'end_time': record_process_end_time,
        'status': 'SUCCESS' if is_success else 'FAILED'
    }))

    migration_id = msg_key.split(':')[0]
    # increment total records processed count
    redis_client.hincrby(f'{migration_id}:stats', 'total_records_processed', 1)

def get_all_message_props(msg: Message) -> tuple:
    source_id = json.loads(msg.value().decode('utf-8')).get('source_id', '')
    msg_key = msg.key().decode('utf-8')
    migration_id = msg_key.split(':')[0]
    entity_name = msg_key.split(':')[-2]
    msg_data = json.loads(redis_client.get(msg_key) or '{}')
    migration_configs = json.loads(redis_client.get(f'{migration_id}:configs') or '{}')
    source_config = get_required_config(migration_configs, entity_name, type='source')
    target_config = get_required_config(migration_configs, entity_name, type='target')
    context = msg_data.get('context')
    source_data = msg_data.get('source_data', {})
    common_source_headers = migration_configs['common']['source']['headers']
    common_target_headers = migration_configs['common']['target']['headers']

    return (msg_key, migration_id, source_id, source_config, target_config, context, source_data, common_source_headers, common_target_headers)

def process_migration_message(consumer: Consumer, msg: Message) -> None:
    record_process_start_time = int(datetime.now().timestamp())
    (
        msg_key,
        migration_id,
        source_id,
        source_config,
        target_config,
        context, source_data,
        common_source_headers,
        common_target_headers
    ) = get_all_message_props(msg)

    if context is None:
        context = {
            'source': {
                source_config['name']: source_data
            },
            'target': {
                target_config['name']: {}
            }
        }

    field_mappings = target_config['fieldMappings']
    
    method_name, query_params, headers, auth_type, method_params = get_target_method_params(target_config['targetExecutor'], context['target'])

    target_request_body = build_request_body(source_data, field_mappings)

    available_args = {
        'method_name': method_name,
        'queryParams': query_params,
        'headers': headers,
        'authType': auth_type,
        'body': target_request_body
    }

    args_to_pick = pick_method_args(common_source_headers, common_target_headers, '', method_name, method_params, available_args)

    result = handler(**args_to_pick)

    is_success = result['status_code'] >= HTTPStatus.OK and result['status_code'] < HTTPStatus.BAD_REQUEST

    record_process_end_time = int(datetime.now().timestamp())
    set_record_status(msg_key, is_success, result, source_id, target_config['name'], target_config['uniqueIdentifier'], record_process_start_time, record_process_end_time)

    if not is_success:
        # Store failed message key in Redis set
        redis_client.sadd(f'{migration_id}_failed_message_keys', msg_key)
        logger.error(f'Message with key {msg_key} failed. Added to Redis set.')
        logger.error(f'Error details: {json.dumps(result)}')
    else:
        context['target'][target_config['name']] = { **result['body'] }
        logger.info(f'Message with key {msg_key} processed successfully.')
        push_child_entities(migration_id, msg_key, context, source_config,
                            common_source_headers, common_target_headers)
        consumer.commit(msg)
    
    return


def main() -> None:
    mig_id = '1234'

    conf = {
        'bootstrap.servers': 'kafka:9092',
        'group.id': 'transformer-group',
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(conf)
    consumer.subscribe(['migration_1234_topic1'])

    start_time = int(datetime.now().timestamp())

    redis_client.set(f'{mig_id}:status', json.dumps({
        'start_time': start_time,
        'status': 'IN_PROGRESS'
    }), nx=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                count = redis_client.hget(f'{mig_id}:stats', 'total_records_processed') or 0
                count = int(count)
                total_records_to_process = json.loads(redis_client.get(f'{mig_id}:configs') or '{}').get('totalRecords', 100)
                if count >= total_records_to_process:
                    current_status = redis_client.get(f'{mig_id}:status')
                    current_status = json.loads(current_status.decode('utf-8')) if current_status else {}
                    end_time = int(datetime.now().timestamp())
                    start_time = json.loads(redis_client.get(f'{mig_id}:status'))['start_time']
                    redis_client.set(f'{mig_id}:status', json.dumps({   
                        **current_status,
                        'end_time': end_time,
                        'total_time_taken': end_time - start_time,
                        'status': 'COMPLETED'
                    }))

                continue

            if msg.error():
                raise KafkaException(msg.error())
        
            process_migration_message(consumer, msg)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    try:    
        main()
    except Exception as e:
        logging.exception('error reason')
        logger.error(f'An error occurred: {e}')
