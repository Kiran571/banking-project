# 🏦 Banking Microservices

![CI](https://github.com/Kiran571/banking-project/actions/workflows/ci.yml/badge.svg)
![Java](https://img.shields.io/badge/Java-17-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1.0-6DB33F)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-event--driven-black)

An event-driven banking backend built as six Spring Boot services. It covers account management, money transfers using a choreography-style Saga, rule-based fraud detection, OTP verification and Razorpay order creation.

> **Status:** learning project, work in progress. See [Known issues](#-known-issues).

## 🧩 Services

| Service | Port | Responsibility |
|---|---|---|
| `api-gateway-service` | 8080 | Routing and Redis-based rate limiting per client IP |
| `account-service` | 8081 | Create, read, block, debit and credit accounts |
| `transaction-service` | 8082 | Transfers, history, OTP verification, compensation |
| `payment-service` | 8083 | Razorpay orders and webhook handling |
| `fraud-detection-service` | 8084 | Velocity, amount and balance checks |
| `notification-service` | 8085 | Consumes events to send alerts (delivery not implemented yet) |

## 🔄 Transfer flow (design)

```mermaid
sequenceDiagram
    participant C as Client
    participant T as Transaction
    participant A as Account
    participant F as Fraud
    C->>T: POST /transfer
    T->>A: Debit sender (Feign)
    T-->>F: transaction.initiated
    alt Clean
        F-->>T: fraud.check.clean
        T-->>A: transaction.completed (credit receiver)
    else Suspicious
        F-->>T: verification.required
        T->>C: OTP via notification (5 min)
        C->>T: POST /{id}/verify
        Note over T,A: Correct OTP: complete. Wrong: refund and block. Expired: refund.
    end
```

### Fraud rules
- More than 5 transactions from one account in 60 seconds
- Amount more than 5× the account's running average
- Amount more than 90% of the balance

## 🛠 Tech stack

Java 17 · Spring Boot · Spring Cloud Gateway · OpenFeign · Apache Kafka · Redis · MySQL 8 · Spring Data JPA · Razorpay SDK · Docker Compose · GitHub Actions (build and Gitleaks secret scan)

## 🚀 Getting started

**Prerequisites:** JDK 17, Maven, Docker.

```bash
git clone https://github.com/Kiran571/banking-project.git
cd banking-project
docker compose up -d      # MySQL, Redis, Zookeeper, Kafka
docker exec mysql mysql -uroot -proot -e "CREATE DATABASE IF NOT EXISTS account_db; CREATE DATABASE IF NOT EXISTS payment_db; CREATE DATABASE IF NOT EXISTS transaction_db;"
```

Create a `.env` file in the project root with your Razorpay **test** keys:

```properties
RAZORPAY_KEY_ID=your_test_key_id
RAZORPAY_KEY_SECRET=your_test_key_secret
```

Run each service in its own terminal:

```bash
mvn -f account-service/pom.xml spring-boot:run
```

## 📡 API

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/v1/accounts` | Create account |
| GET | `/api/v1/accounts/{accountNumber}/balance` | Get account details and balance |
| PUT | `/api/v1/accounts/{accountNumber}/block` | Block account |
| PUT | `/api/v1/accounts/{accountNumber}/deduct?amount=` | Debit |
| PUT | `/api/v1/accounts/{accountNumber}/credit?amount=` | Credit |
| POST | `/api/v1/transactions/transfer` | Transfer money |
| GET | `/api/v1/transactions/{transactionId}` | Get transaction |
| GET | `/api/v1/transactions/account/{accountNumber}` | Sent transactions |
| POST | `/api/v1/transactions/{transactionId}/verify?otp=` | Verify OTP |
| POST | `/api/v1/payments/create-order` | Create Razorpay order |
| POST | `/api/v1/payments/webhook` | Razorpay webhook |

## 🐞 Known issues

- The `verification.required` consumer is not wired up, so the OTP flow does not run.
- The fraud and transaction Feign clients expect a number, but the balance endpoint returns an object.
- Services share one Kafka consumer group, so some events reach only one of them.
- Gateway paths use singular `account` / `transaction`; the APIs use plurals.
- The Razorpay secret is not injected correctly, and the currency value is invalid.
- Webhook signatures are not verified.

## 🗺 Roadmap

- Fix the issues above
- Add unit and integration tests
- Dockerize all services
- Send real email notifications
