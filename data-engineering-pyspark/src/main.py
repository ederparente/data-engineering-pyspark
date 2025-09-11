# src/main.py
import logging
from session.spark_session import SparkSessionManager
from pipeline.pipeline import Pipeline
from io_utils.data_handler import data_handler
from processing.transformations import transformations
from config.settings import settings



def main():
    """
    Função principal que atua como a "Raiz de Composição".
    Configura e executa o pipeline.
    """
    # 1. Inicialização da sessão Spark
    spark = SparkSessionManager.get_spark_session(
        "Análise de Pedidos com pagamentos recusados"
    )

    try:
        # 2. Injeção de Dependência e Execução
        # A sessão Spark é "injetada" na criação do pipeline
        pipeline = Pipeline(spark)
        pipeline.run()

    except Exception as e:
        logging.error(f"Ocorreu um erro inesperado na execução do programa: {e}")
    finally:
        if spark:
            spark.stop()
            logging.info("Sessão Spark finalizada.")

    # 3. Finalização
    spark.stop()


# Crie a configuração do logging
def configurar_logging():
    """Configura o logging para todo o projeto."""
    logging.basicConfig(
        # Nível mínimo de severidade para ser registrado.
        # DEBUG < INFO < WARNING < ERROR < CRITICAL
        level=logging.INFO,
        # Formato da mensagem de log.
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        # Lista de handlers. Aqui, estamos logando para um arquivo e para o console.
        handlers=[
            logging.FileHandler("data-engineering-pyspark.log"),  # Log para arquivo
            logging.StreamHandler(),  # Log para o console (terminal)
        ],
    )
    logging.info("Logging configurado.")


if __name__ == "__main__":

    configurar_logging()

    logging.info("Aplicação iniciada.")

    main()
