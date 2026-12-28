pipeline {
    agent any
    options {
        disableConcurrentBuilds()
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
    }
    environment {
        CI_PROJECT = "airline-ci-${UUID.randomUUID().toString().take(8)}"
        API_PORT = ''
        GRAFANA_PORT = ''
    }
    stages {
        stage('Build and unit tests') {
            steps {
                sh 'docker run --rm --user "$(id -u):$(id -g)" -e MAVEN_CONFIG=/tmp/.m2 -e MAVEN_OPTS=-Duser.home=/tmp -v "$WORKSPACE:/workspace" -w /workspace maven:3.9.9-eclipse-temurin-17 mvn -B -ntp verify'
            }
            post {
                always {
                    junit allowEmptyResults: true, testResults: 'target/surefire-reports/*.xml'
                }
            }
        }
        stage('Integration test') {
            steps {
                sh '''
                    docker compose -p "$CI_PROJECT" up -d --build
                    PORT=$(docker compose -p "$CI_PROJECT" port api 8080 | sed 's/.*://')
                    python3 scripts/smoke.py "http://127.0.0.1:$PORT"
                '''
            }
            post {
                failure {
                    sh 'docker compose -p "$CI_PROJECT" logs --no-color --tail=100 || true'
                }
                cleanup {
                    sh 'docker compose -p "$CI_PROJECT" down --volumes --remove-orphans'
                }
            }
        }
        stage('Deploy') {
            when { branch 'main' }
            environment {
                API_PORT = '8080'
                GRAFANA_PORT = '3000'
                DB_PASSWORD = credentials('airline-db-password')
                MINIO_ACCESS_KEY = credentials('airline-minio-user')
                MINIO_SECRET_KEY = credentials('airline-minio-password')
                GRAFANA_PASSWORD = credentials('airline-grafana-password')
            }
            steps {
                sh '''
                    docker compose -p airline-platform up -d --build --remove-orphans
                    python3 scripts/smoke.py http://127.0.0.1:8080
                '''
            }
        }
    }
}
