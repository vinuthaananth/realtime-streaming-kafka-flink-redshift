from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.restart_strategy import RestartStrategies
from pyflink.common.typeinfo import Types
from pyflink.table import expressions as expr
import json

# 1. Execution environment
env = StreamExecutionEnvironment.get_execution_environment()
env.set_restart_strategy(RestartStrategies.fixed_delay_restart(3, 10000))

# Enable checkpointing every 60s
env.enable_checkpointing(60000)

t_env = StreamTableEnvironment.create(env)

# 2. Kafka source (raw bytes → string)
kafka_source = KafkaSource.builder() \
    .set_bootstrap_servers("kafka:9092") \
    .set_topics("events") \
    .set_group_id("flink-consumer-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

stream = env.from_source(
    source=kafka_source,
    watermark_strategy=WatermarkStrategy.no_watermarks(),
    source_name="Kafka Source"
)

# 3. Parse JSON → dict → Python tuple with type info
def parse_event(raw: str):
    try:
        d = json.loads(raw)
        return (
            d.get("event_id", ""),
            d.get("user_id", ""),
            d.get("action", ""),
            d.get("item", ""),
            float(d.get("price", 0.0)),
            d.get("timestamp", "")
        )
    except Exception as e:
        print(f"[parse_error] {e} | raw={raw}")
        return ("", "", "", "", 0.0, "")

parsed_stream = stream.map(
    parse_event,
    output_type=Types.TUPLE([
        Types.STRING(),   # event_id
        Types.STRING(),   # user_id
        Types.STRING(),   # action
        Types.STRING(),   # item
        Types.DOUBLE(),   # price
        Types.STRING()    # timestamp
    ])
)

# 4. Convert DataStream → Flink Table with explicit schema
table = t_env.from_data_stream(
    parsed_stream,
    expr.col("f0").alias("event_id"),
    expr.col("f1").alias("user_id"),
    expr.col("f2").alias("action"),
    expr.col("f3").alias("item"),
    expr.col("f4").alias("price"),
    expr.col("f5").alias("timestamp")
)

# 5. Register existing Redshift table as a sink
t_env.execute_sql("""
CREATE TABLE events_sink (
    event_id STRING,
    user_id STRING,
    action STRING,
    item STRING,
    price DOUBLE,
    `timestamp` STRING
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://realtime-wn.**********.us-east-1.redshift-serverless.amazonaws.com:5439/dev',
  'table-name' = 'events',   -- existing table in Redshift
  'driver' = 'org.postgresql.Driver',
  'username' = '****',
  'password' = '******'
)
""")

# 6. Write into Redshift
table.execute_insert("events_sink").wait()
