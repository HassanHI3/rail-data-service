# Darwin Kafka consumer on Fargate Spot, ARM64, 0.25 vCPU / 0.5 GB.
# One task is plenty for the Push Port's volume.

resource "aws_ecr_repository" "ingestor" {
  name                 = "${local.prefix}-ingestor"
  image_tag_mutability = "MUTABLE"
  force_delete         = false

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "ingestor" {
  repository = aws_ecr_repository.ingestor.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
}

resource "aws_ecs_cluster" "main" {
  name = local.prefix

  setting {
    name  = "containerInsights"
    value = "disabled" # extra cost, not needed for one task
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
}

resource "aws_cloudwatch_log_group" "ingestor" {
  name              = "/ecs/${local.prefix}-ingestor"
  retention_in_days = var.log_retention_days
}

# --- IAM ------------------------------------------------------------------- #

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

# Used by ECS itself: pull the image, read secrets, write logs.
resource "aws_iam_role" "ingestor_execution" {
  name               = "${local.prefix}-ingestor-exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "ingestor_execution" {
  role       = aws_iam_role.ingestor_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "ingestor_execution_ssm" {
  name = "read-kafka-secrets"
  role = aws_iam_role.ingestor_execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["ssm:GetParameters"]
      Resource = [aws_ssm_parameter.kafka_username.arn, aws_ssm_parameter.kafka_password.arn]
    }]
  })
}

# Used by our code: only allowed to send to the ingest queue.
resource "aws_iam_role" "ingestor_task" {
  name               = "${local.prefix}-ingestor-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy" "ingestor_task" {
  name = "send-to-ingest-queue"
  role = aws_iam_role.ingestor_task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = aws_sqs_queue.ingest.arn
    }]
  })
}

# --- task + service ---------------------------------------------------------- #

resource "aws_ecs_task_definition" "ingestor" {
  family                   = "${local.prefix}-ingestor"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.ingestor_execution.arn
  task_role_arn            = aws_iam_role.ingestor_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name      = "ingestor"
    image     = "${aws_ecr_repository.ingestor.repository_url}:${var.ingestor_image_tag}"
    essential = true

    environment = [
      { name = "KAFKA_BOOTSTRAP_SERVERS", value = var.kafka_bootstrap_servers },
      { name = "KAFKA_TOPIC", value = var.kafka_topic },
      { name = "KAFKA_GROUP_ID", value = var.kafka_group_id },
      { name = "SQS_QUEUE_URL", value = aws_sqs_queue.ingest.url },
      { name = "AWS_REGION", value = var.region },
    ]

    secrets = [
      { name = "KAFKA_USERNAME", valueFrom = aws_ssm_parameter.kafka_username.arn },
      { name = "KAFKA_PASSWORD", valueFrom = aws_ssm_parameter.kafka_password.arn },
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.ingestor.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "ingestor"
      }
    }

    # Gives the process time to flush its last batch on Spot interruption.
    stopTimeout = 60
  }])
}

resource "aws_ecs_service" "ingestor" {
  name            = "${local.prefix}-ingestor"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.ingestor.arn
  desired_count   = var.ingestor_enabled && var.kafka_bootstrap_servers != "" ? 1 : 0

  # Only one consumer at a time so the group doesn't rebalance on deploys.
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  capacity_provider_strategy {
    capacity_provider = var.ingestor_use_spot ? "FARGATE_SPOT" : "FARGATE"
    weight            = 1
  }

  network_configuration {
    subnets          = aws_subnet.public[*].id
    security_groups  = [aws_security_group.ingestor.id]
    assign_public_ip = true # no NAT gateway, see network.tf
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  depends_on = [aws_ecs_cluster_capacity_providers.main]
}
