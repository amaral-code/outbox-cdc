# 0003: evolução de schema com o pipeline no ar

- Status: aceito
- Data: 2026-12-14

## Contexto
O pedido ganhou um campo (`coupon`). Produtor (Postgres), tópico e consumidor (ClickHouse)
são implantados separadamente, e parar o pipeline para migrar significaria acumular atraso
e arriscar o slot reter WAL demais.

## Decisão
Mudança **aditiva** e em duas etapas, sempre produtor primeiro:
1. **Postgres** (`0005_cupom.sql`): coluna `nullable` (o `ALTER` é só de catálogo, sem reescrever
   a tabela) e o evento passa a levar `"coupon"`. A função `criar_pedido` ganha um parâmetro
   com `default`, então quem chama com a assinatura antiga continua funcionando. A antiga é
   removida explicitamente para não sobrar uma sobrecarga.
2. **ClickHouse** (`05_cupom.sql`): o consumidor é *tolerant reader*
   (`input_format_skip_unknown_fields = 1`), então até a migração dele o campo novo é
   ignorado, sem erro. A tabela Kafka não aceita `ALTER`: as MVs são removidas, a tabela é
   recriada com a coluna e as MVs voltam. O consumer group é o mesmo, então a leitura
   continua do último offset confirmado.

Remover ou renomear campo segue o caminho inverso (consumidor primeiro), em versões separadas.

## Verificação
`tests/e2e/evolucao_schema.sh`: tráfego contínuo durante as duas migrações, 0 erros no
gerador, reconciliação sem divergência e cupons visíveis no OLAP.

## Consequências
- Eventos ingeridos antes da etapa 2 ficam sem `coupon` no ClickHouse. Para um pedido, a
  próxima transição traz o campo (a versão maior vence no `ReplacingMergeTree`); para
  preencher tudo, reprocessar o tópico a partir de um offset (runbook).
- Entre o `DROP` e o `CREATE` da tabela Kafka o consumo para por alguns milissegundos; os
  eventos ficam no tópico.
