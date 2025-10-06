# Tiltfile

# Apply the Redis Kubernetes manifest
k8s_yaml("./localkube/redis.yaml")

allow_k8s_contexts('dev')

# Forward Redis port so you can connect from your local machine
k8s_resource("redis", port_forwards=["6379:6379"])

# Kafka
k8s_yaml("./localkube/kafka.yaml")
k8s_resource("kafka", port_forwards=["9092:9092"])

# Kafka UI
k8s_yaml("./localkube/kafka-ui.yaml")
k8s_resource("kafka-ui", port_forwards=["8080:8080"])



# Name of the Docker image
docker_image_rc = 'producer'

# Build Docker image using existing Dockerfile in project root
docker_build(docker_image_rc, context='./producer', dockerfile='./producer/Dockerfile')

# Apply Kubernetes YAMLs
k8s_yaml([
    './localkube/producer.yaml',
])

docker_image_consumer = 'consumer'

# Build Docker image using existing Dockerfile in project root
docker_build(docker_image_consumer, context='./consumer', dockerfile='./consumer/Dockerfile')

# Apply Kubernetes YAMLs
k8s_yaml([
    './localkube/consumer.yaml',
])