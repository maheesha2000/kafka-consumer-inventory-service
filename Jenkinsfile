// CI/CD for inventory-service. Every service lives in its own repository with its own pipeline.
//   1. Build + test this project (in a Maven container, so the agent needs only Docker)
//   2. Build its image and push it to Amazon ECR
//   3. Restart only this service on the EC2 host, then smoke-test it
//
// Jenkins job: Pipeline from SCM, this repository, script path "Jenkinsfile".
// Prerequisite: the shared Kafka runtime was deployed once by the kafka-infra job
// (kafka-producer-order-service repo, infra/Jenkinsfile), which puts docker-compose.yml on the EC2 host.
//
// Jenkins needs (see docs/AWS-DEPLOYMENT.md in kafka-producer-order-service):
//   - Agent with Docker and AWS CLI v2
//   - Plugins: Pipeline, Git, SSH Agent, AWS Credentials (CloudBees), JUnit
//   - Credential 'aws-jenkins'  (kind: AWS Credentials) with ECR push rights
//   - Credential 'ec2-ssh-key'  (kind: SSH Username with private key, user ec2-user)

pipeline {
    agent any

    parameters {
        string(name: 'AWS_REGION',     defaultValue: 'us-east-1', description: 'AWS region of ECR and EC2')
        string(name: 'AWS_ACCOUNT_ID', defaultValue: '',          description: '12-digit AWS account id')
        string(name: 'EC2_HOST',       defaultValue: '',          description: 'Public DNS or IP of the lab EC2 instance')
        booleanParam(name: 'DEPLOY',   defaultValue: true,        description: 'Deploy to EC2 after pushing the image')
    }

    options {
        timestamps()
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    environment {
        SERVICE      = 'inventory-service'
        HEALTH_PORT  = '8090'
        TAG_VAR      = 'INVENTORY_SERVICE_TAG'
        IMAGE_TAG    = "${env.BUILD_NUMBER}-${env.GIT_COMMIT ? env.GIT_COMMIT.take(7) : 'local'}"
        REGISTRY     = "${params.AWS_ACCOUNT_ID}.dkr.ecr.${params.AWS_REGION}.amazonaws.com"
        IMAGE_PREFIX = "${params.AWS_ACCOUNT_ID}.dkr.ecr.${params.AWS_REGION}.amazonaws.com/kafka-orders-lab"
        IMAGE        = "${params.AWS_ACCOUNT_ID}.dkr.ecr.${params.AWS_REGION}.amazonaws.com/kafka-orders-lab/inventory-service"
        DOCKER_BUILDKIT = '1'
    }

    stages {
        stage('Check parameters') {
            steps {
                script {
                    if (!(params.AWS_ACCOUNT_ID ==~ /\d{12}/)) {
                        error 'Set AWS_ACCOUNT_ID (12 digits) when you run the job.'
                    }
                    if (params.DEPLOY && !params.EC2_HOST?.trim()) {
                        error 'Set EC2_HOST, or untick DEPLOY.'
                    }
                }
            }
        }

        stage('Build & test') {
            steps {
                // Tests start an embedded Kafka broker, so no external Kafka is needed.
                sh '''
                  docker run --rm -u "$(id -u):$(id -g)" \
                    -v "$PWD":/src -w /src \
                    -v "$HOME/.m2":/var/maven/.m2 -e MAVEN_CONFIG=/var/maven/.m2 \
                    maven:3.9-eclipse-temurin-21 \
                    mvn -B -Duser.home=/var/maven verify
                '''
            }
            post {
                always { junit allowEmptyResults: true, testResults: 'target/surefire-reports/*.xml' }
            }
        }

        stage('Build image') {
            steps {
                sh 'docker build -t "$IMAGE:$IMAGE_TAG" -t "$IMAGE:latest" .'
            }
        }

        stage('Push to ECR') {
            steps {
                withCredentials([[$class: 'AmazonWebServicesCredentialsBinding', credentialsId: 'aws-jenkins']]) {
                    sh '''
                      aws ecr get-login-password --region "$AWS_REGION" | docker login --username AWS --password-stdin "$REGISTRY"
                      docker push "$IMAGE:$IMAGE_TAG"
                      docker push "$IMAGE:latest"
                    '''
                }
            }
        }

        stage('Deploy to EC2') {
            when { expression { params.DEPLOY } }
            steps {
                sshagent(credentials: ['ec2-ssh-key']) {
                    sh '''
                      SSH="ssh -o StrictHostKeyChecking=accept-new ec2-user@$EC2_HOST"
                      # docker-compose.yml (Kafka, Kafka UI, all services) is put on the host by the
                      # kafka-infra pipeline (infra/Jenkinsfile in kafka-producer-order-service). Fail clearly if it has not run yet.
                      $SSH 'test -f ~/kafka-orders-lab/docker-compose.yml' \
                        || { echo 'Run the kafka-infra Jenkins job first (kafka-producer-order-service, infra/Jenkinsfile).'; exit 1; }

                      # Update only THIS service's tag in .env, then restart only this service.
                      # Kafka starts too if it is not running yet (depends_on).
                      $SSH "cd ~/kafka-orders-lab && touch .env \
                        && sed -i -e '/^IMAGE_PREFIX=/d' -e '/^$TAG_VAR=/d' .env \
                        && echo 'IMAGE_PREFIX=$IMAGE_PREFIX' >> .env \
                        && echo '$TAG_VAR=$IMAGE_TAG' >> .env \
                        && aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $REGISTRY \
                        && docker compose pull $SERVICE \
                        && docker compose up -d --no-build $SERVICE \
                        && docker image prune -f"
                    '''
                }
            }
        }

        stage('Smoke test') {
            when { expression { params.DEPLOY } }
            steps {
                sshagent(credentials: ['ec2-ssh-key']) {
                    sh '''
                      ssh ec2-user@$EC2_HOST "
                        for i in \\$(seq 1 30); do
                          curl -fs http://localhost:$HEALTH_PORT/actuator/health | grep -q UP && echo '$SERVICE is UP' && exit 0
                          sleep 5
                        done
                        echo '$SERVICE NOT healthy'
                        docker compose -f ~/kafka-orders-lab/docker-compose.yml logs --tail=80 $SERVICE
                        exit 1"
                    '''
                }
            }
        }
    }

    post {
        always {
            sh 'docker image prune -f || true'
        }
    }
}
