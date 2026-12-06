# Databricks notebook source
from pyspark.sql.functions import col, regexp_replace, lit, first, trim, lower, sha2

catalog = "workspace"
schema = "default"

# 1. Ler cadastros da Bronze
df_cli_loja = spark.table(f"{catalog}.{schema}.clientes_loja_bronze").select(
    regexp_replace(col("cpf"), "[^0-9]", "").alias("cpf_cliente"),
    col("nome"), col("email"), col("nivel"), lit("loja").alias("origem")
)

df_cli_app = spark.table(f"{catalog}.{schema}.clientes_app_bronze").select(
    regexp_replace(col("cpf"), "[^0-9]", "").alias("cpf_cliente"),
    col("nome"), col("email"), col("plano").alias("nivel"), lit("app").alias("origem")
)

# 2. Unir as duas fontes
df_clientes_unidos = df_cli_loja.unionByName(df_cli_app)

# 3. Agrupar por CPF para resolver duplicatas (ex: mesma pessoa na loja e no app)
# Usamos 'first' com ignorenulls=True para pegar o primeiro valor válido encontrado
df_clientes_silver = df_clientes_unidos.groupBy("cpf_cliente").agg(
    first(trim(col("nome")), ignorenulls=True).alias("nome"),
    first(trim(lower(col("email"))), ignorenulls=True).alias("email"),
    first(col("nivel"), ignorenulls=True).alias("nivel"),
    sha2(col("cpf_cliente"), 256).alias("cliente_sk") # Gera um hash seguro como chave substituta
)

# 4. Gravar na Silver
df_clientes_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.clientes_silver")

print(f"✓ clientes_silver criada com {df_clientes_silver.count()} clientes únicos")

# COMMAND ----------

from pyspark.sql.functions import to_date, sum, round

# Ler vendas válidas da Silver
df_vendas_silver = spark.table(f"{catalog}.{schema}.vendas_silver")

# Calcular faturamento (quantidade * preço unitário)
df_faturamento_dia = df_vendas_silver.groupBy(
    to_date("data_hora").alias("data"), 
    "canal"
).agg(
    round(sum(col("quantidade") * col("preco_unit")), 2).alias("faturamento_total") # <-- Adicionado round
).orderBy("data", "canal")

# Gravar na Gold
df_faturamento_dia.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.gold_faturamento_dia")

print("✓ gold_faturamento_dia criada")
display(df_faturamento_dia)

# COMMAND ----------

from pyspark.sql.functions import col, sum, desc

# 1. Garantir que as colunas são numéricas antes de multiplicar
df_vendas_numerico = df_vendas_silver.withColumn("qtd_num", col("quantidade").cast("double")) \
                                     .withColumn("preco_num", col("preco_unit").cast("double"))

# 2. Calcular gasto total por CPF nas vendas
df_gasto_por_cpf = df_vendas_numerico.groupBy("cpf_cliente").agg(
    sum(col("qtd_num") * col("preco_num")).alias("faturamento_total")
)

# 3. Unir com a tabela de clientes para trazer o nome e o cliente_sk
df_clientes_silver_tbl = spark.table(f"{catalog}.{schema}.clientes_silver")

df_gasto_cliente = df_gasto_por_cpf.join(
    df_clientes_silver_tbl,
    "cpf_cliente",
    "left"
).select(
    col("cliente_sk"),
    col("cpf_cliente"),
    col("nome"),
    col("faturamento_total")
).orderBy(desc("faturamento_total"))

# DEBUG: Verificar se há dados antes de gravar
linhas_para_gold = df_gasto_cliente.count()
print(f"🔍 DEBUG: Linhas que irão para gold_gasto_cliente: {linhas_para_gold}")

if linhas_para_gold > 0:
    # Gravar na Gold
    df_gasto_cliente.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"{catalog}.{schema}.gold_gasto_cliente")
    print("✓ gold_gasto_cliente criada com sucesso!")
    display(df_gasto_cliente.limit(5))
else:
    print("⚠️ ATENÇÃO: Nenhum dado para gravar na gold_gasto_cliente. Verifique a Silver.")

# COMMAND ----------

from pyspark.sql.functions import sum, col

# 1. Linhas na bronze de vendas (loja + app)
bronze_loja = spark.table(f"{catalog}.{schema}.vendas_loja_bronze").count()
bronze_app = spark.table(f"{catalog}.{schema}.vendas_app_bronze").count()
total_bronze = bronze_loja + bronze_app

# 2. Itens distintos (item_id) na bronze
df_bronze_union = spark.table(f"{catalog}.{schema}.vendas_loja_bronze").select("item_id").union(
    spark.table(f"{catalog}.{schema}.vendas_app_bronze").select(col("cod_item").alias("item_id"))
)
itens_distintos_bronze = df_bronze_union.select("item_id").distinct().count()

# 3. Linhas na silver e quarentena
silver_count = spark.table(f"{catalog}.{schema}.vendas_silver").count()
quarentena_count = spark.table(f"{catalog}.{schema}.vendas_quarentena").count()

# 4. Defeitos na quarentena
df_quarentena = spark.table(f"{catalog}.{schema}.vendas_quarentena")
campos_ausentes = df_quarentena.filter(col("motivo_quarentena") == "Campos obrigatórios ausentes").count()
qtd_invalida = df_quarentena.filter(col("motivo_quarentena") == "Quantidade inválida (<= 0)").count()
preco_invalido = df_quarentena.filter(col("motivo_quarentena") == "Preço inválido (<= 0)").count()
produto_fora = df_quarentena.filter(col("motivo_quarentena") == "Produto fora do cadastro").count()

# 5. Faturamentos
faturamento_loja = spark.table(f"{catalog}.{schema}.gold_faturamento_dia").filter(col("canal") == "loja").select(sum("faturamento_total")).first()[0] or 0.0
faturamento_app = spark.table(f"{catalog}.{schema}.gold_faturamento_dia").filter(col("canal") == "app").select(sum("faturamento_total")).first()[0] or 0.0
faturamento_total = faturamento_loja + faturamento_app

# 6. Clientes
clientes_bronze = spark.table(f"{catalog}.{schema}.clientes_loja_bronze").count() + spark.table(f"{catalog}.{schema}.clientes_app_bronze").count()
clientes_silver_count = spark.table(f"{catalog}.{schema}.clientes_silver").count()

# 7. Cliente de maior gasto (com tratamento de erro)
print("=" * 60)
print("📊 NÚMEROS PARA A SEÇÃO 7 DO RELATÓRIO (LOTE 1)")
print("=" * 60)
print(f"Linhas na bronze de vendas (loja + app) : {total_bronze}")
print(f"Itens distintos (item_id) na bronze     : {itens_distintos_bronze}")
print(f"Linhas na silver de vendas              : {silver_count}")
print(f"Quarentena: campos obrigatórios ausentes: {campos_ausentes}")
print(f"Quarentena: quantidade <= 0             : {qtd_invalida}")
print(f"Quarentena: preço <= 0                  : {preco_invalido}")
print(f"Quarentena: produto fora do cadastro    : {produto_fora}")
print(f"Faturamento da loja (R$)                : {faturamento_loja:.2f}")
print(f"Faturamento do app (R$)                 : {faturamento_app:.2f}")
print(f"Faturamento total (R$)                  : {faturamento_total:.2f}")
print(f"Clientes na bronze (loja + app)         : {clientes_bronze}")
print(f"Clientes na silver                      : {clientes_silver_count}")
# ... (mantenha todo o código anterior da Célula 4 até a parte dos clientes) ...

print(f"Clientes na bronze (loja + app)         : {clientes_bronze}")
print(f"Clientes na silver                      : {clientes_silver_count}")

try:
    df_gasto_cliente_table = spark.table(f"{catalog}.{schema}.gold_gasto_cliente")
    if df_gasto_cliente_table.count() > 0:
        # Pega o cliente com maior faturamento
        maior_gasto = df_gasto_cliente_table.orderBy(col("faturamento_total").desc()).first()
        
        # Lógica para tratar CPF vazio ou nulo
        cpf_raw = maior_gasto['cpf_cliente']
        if not cpf_raw or str(cpf_raw).strip() == "" or str(cpf_raw) == "null":
            cliente_info = "Cliente Anônimo (CPF não informado)"
        else:
            # Se tiver CPF, mostra o início do cliente_sk
            sk_raw = maior_gasto['cliente_sk']
            cliente_info = f"CPF {cpf_raw} (sk: {str(sk_raw)[:12]}...)"
            
        faturamento_str = f"{maior_gasto['faturamento_total']:.2f}" if maior_gasto['faturamento_total'] else "0.00"
        print(f"Cliente de maior gasto                : {cliente_info} | Valor: R$ {faturamento_str}")
    else:
        print("Cliente de maior gasto                : Tabela vazia")
except Exception as e:
    print(f"Cliente de maior gasto                : Erro ao ler ({e})")

print("=" * 60)