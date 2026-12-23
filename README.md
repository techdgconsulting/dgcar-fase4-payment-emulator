# Payment Emulator

## Cobertura de testes

Em 17/12/2026, nove testes passaram com coverage.py: 165/167 linhas; a métrica combinada de linhas e desvios exibida foi 98%. Os endpoints operacionais `/live` e `/ready` são usados nas probes locais, conforme ADR-201. O relatório local não comprova execução do pipeline remoto.

Instale as dependências de teste com `python -m pip install -r requirements-test.txt`. Execute `python -m coverage run --branch --source=emulator -m unittest -v`, seguido de `python -m coverage report` e `python -m coverage xml`. A medição abrange o módulo de produção e inclui desvios; o relatório XML gerado é local e ignorado pelo Git. A política e os limites estão registrados na ADR-138 do repositório de documentação.

Serviço independente de simulação de pagamentos da Fase 4. Não movimenta dinheiro, não recebe dados de cartão e não se conecta ao Mercado Pago. Adota apenas um subconjunto próprio inspirado em sua API: não há garantia de compatibilidade integral.

`k8s/deployment.yaml` prepara Deployment, Service interno e PVC para o SQLite. O Secret `payment-segredos` contém `api-token` e `webhook-secret`; o destino padrão do webhook no manifesto é o Service interno `billing-pagamentos`. A ADR-190 descreve a validação parcial em Kubernetes local e os limites de armazenamento, rede e transporte.

## Execução local

Requer Python 3.10 ou superior. Defina `PAYMENT_API_TOKEN` e `PAYMENT_WEBHOOK_SECRET` com pelo menos 32 caracteres cada, `PAYMENT_WEBHOOK_URL` com o endereço configurado do receptor e, opcionalmente, `PAYMENT_DB`, `PAYMENT_PORT` e `PAYMENT_BIND`. Execute `python emulator.py`. A API escuta por padrão em `127.0.0.1:8090`. Execute `python -m unittest -v` para validar os testes.

`POST /v1/payments` recebe `Authorization: Bearer <token>`, `X-Idempotency-Key` e JSON com `external_reference` (UUID), `transaction_amount` (decimal positivo, até duas casas) e `simulation_result` (`approved` ou `rejected`). Retorna 201 na criação, 200 na repetição equivalente e 409 quando a chave é reutilizada com conteúdo diferente. `GET /v1/payments/{id}` consulta um pagamento com o mesmo token.

O resultado e um evento são persistidos juntos em SQLite. O envio é repetido até que o destino responda 2xx; a entrega é pelo menos uma vez. O webhook contém `id`, `type`, `action`, `data.id`, `external_reference`, `transaction_amount` e `status`. O cabeçalho `X-DGCar-Event-Id` identifica o evento e `X-DGCar-Signature` contém `sha256=<HMAC-SHA256 em hexadecimal>`, calculado sobre os bytes exatos do corpo com `PAYMENT_WEBHOOK_SECRET`. O receptor deve verificar a assinatura com comparação em tempo constante, validar a relação com sua cobrança e processar o identificador do evento de forma idempotente antes de confirmar o recebimento.

SQLite e o worker destinam-se à validação local, com uma instância e armazenamento persistente. Não usar réplicas ou armazenamento efêmero como implantação de produção. O contrato de webhook é próprio, não implementa a assinatura oficial do Mercado Pago.

O Billing possui uma integração local experimental que inicia pagamentos e recebe o webhook. O teste `FluxoPagamentoEmuladorTest`, no repositório do Billing, executa este processo com PostgreSQL temporário e simula falha e reentrega do webhook. O resultado de tentativas iniciadas pela Saga é publicado pelo Billing; a ADR-135 descreve a correlação e a validação integrada. A implantação Kubernetes, a análise de qualidade e o fluxo completo desde a abertura permanecem necessários. O workflow deste repositório executa os testes e o build da imagem; ainda não realiza deploy.
