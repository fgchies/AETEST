Solução proposta para o desafio técnico. 

EXERCÍCIO 1 – SQL – Arquivo Exercício1.sql

Para considerar uma transação como faturada foram aplicadas duas regras:

- release_date IS NOT NULL 
Considerei que o release date NULL não configuraria como faturado pois parece indicar o momento que o pagamento foi confirmado.

- purchase_status = 'APROVADA'
Com base no diagrama compartilhado.

Quais são os 50 maiores produtores em faturamento ($) de 2021?
Detalhes da query:

- filtro para o ano 2021
- COALESCE para evitar problemas com NULLs
- Ordenado por faturamento e limitado aos top 50

Quais são os 2 produtos que mais faturaram ($) de cada produtor?
Detalhes da query:

- CTE product_faturado
Calcula quanto cada produto faturou por produtor. 
Join entre purchase e product_item usando prod_item_id e prod_item_partition 

- CTE rank
Ranking dos produtos por produtor(Consideranto item_quantity x purchase_value como faturamento) 
DENSE_RANK() para permitir empate.

- Query final
Retorna produtos com ranking 1 ou 2 que são os 2 produtos que mais faturaram por produtor.

------------------------------------------------------------

EXERCÍCIO 2 – MODELAGEM E ETL - Folder Exercício2_ETL

ARQUITETURA UTILIZADA

Utilizado medallion architecture, considerando que as tabelas disponibilizadas seriam a camada Bronze do ETL

Bronze: 

- bronze.purchase
- bronze.product_item
- bronze.purchase_extra_info

Silver:

- silver.purchase_state_daily
- silver.product_item_state_daily
- silver.purchase_extra_info_state_daily

A definição dessas tabelas está no arquivo: silver_gold_tables_init.sql

A camada Silver consolida os eventos e gera um snapshot diário com o estado mais recente de cada registro.

Detalhes:

1) Filtra os registros com transaction_date <= snapshot_date, considerando apenas os eventos disponíveis até a data do snapshot.

2) Particiona os registros pela chave da entidade (purchase_id ou prod_item_id + prod_item_partition)

3) Ordena cada grupo por transaction_datetime DESC e transaction_date DESC

4) Utiliza row_number() e mantem apenas o registro com row_num = 1, que representa o último estado no dia

Como as três tabelas podem receber atualizações em momentos diferentes, se uma tabela não recebeu a atualização em determinado dia, o último estado é repetido automaticamente.

Para resultados históricos não serem alterados antes de gravar um snapshot verifico se a data já existe na tabela(função fail_if_snapshot_exists())

As tabelas foram criadas utilizando Delta Lake pois fornece suporte a transações ACID, controle de schema caso aconteçam alterações em Bronze, evita que múltiplos processos gravando os dados não gerem conflito e gerenciamento das partições.
Todas as tabelas são particionadas por snapshot_date.

Gold:

- gold.gmv_daily_by_subsidiary_snapshot

A definição dessa tabela está no arquivo: silver_gold_tables_init.sql

A camada Gold consolida os dados da Silver e gera o dataset analítico final com o GMV diário por subsidiária.

Detalhes:

1) Filtra apenas transações com release_date preenchido(Seguindo a mesma lógica utilizada anteriormente) e purchase_status = 'APROVADA'.

2) Realiza o join entre as 3 tabelas Silver utilizando LEFT JOIN por conta dos eventos chegando em momentos distintos.

3) Agrupa os dados por snapshot_date, gmv_date e subsidiary, calculando o GMV e métricas adicionais.

Para evitar perdas quando informações ainda não chegaram, foram criadas duas métricas de qualidade:

dq_missing_item_cnt e dq_missing_subsidiary_cnt

Caso a subsidiária ainda não esteja disponível, o valor é substituído por "unknown".

O valor do GMV é calculado utilizando purchase_total_value para evitar inconsistências percebidas entre item_quantity e purchase_value nas imagens do Exercício 1, o que poderia gerar resultados incorretos ao calcular o valor a partir dos itens.(No caso das inconsistências não percebi nada relevante nas imagems do exercício 2 mas preferi manter como premissa as do Exercicio 1 por se tratar da mesma base independente da diferença entre eventos e corrente).

Assim como na Silver, a tabela é gravada em Delta Lake e particionada por snapshot_date.

Consultas Finais:

 - queries_final_user.sql

O arquivo contém exemplos de consultas para o usuário final considerando usuários com pouco conhecimento em SQL e sugerindo a utilização de views para facilitar a execução.

Stack utilizada:

- PySpark
Utilizado para implementação do pipeline de processamento, incluindo joins entre tabelas, agregações e geração dos snapshots diários.

- Delta Lake
Utilizado como formato de armazenamento das tabelas Silver e Gold, garantindo a consistência dos dados.

- SQL
Utilizado para consultas do usuário final e criação das tabelas.