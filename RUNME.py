# Databricks notebook source
# MAGIC %md このノートブックは、ソリューションアクセラレーターを実行するための関連クラスターをセットアップします。また、実行順序を示すワークフローも作成します。ぜひご活用ください！
# MAGIC 🎉
# MAGIC
# MAGIC **手順**
# MAGIC 1. このノートブックをクラスターにアタッチし、「Run All」を実行するだけです。マルチステップジョブとジョブで使用するクラスターが自動的に作成され、ノートブックの最後のブロックにハイパーリンクが表示されます。
# MAGIC
# MAGIC 2. アクセラレーターノートブックを実行します：マルチステップジョブページを自由に探索して **ワークフローを実行** するか、クラスターを使って **ノートブックをインタラクティブに実行** して、このソリューションアクセラレーターの動作を確認してください。
# MAGIC
# MAGIC     2a. **ワークフローを実行する場合**: ワークフローリンクに移動して `Run Now` 💥 をクリックしてください。
# MAGIC
# MAGIC     2b. **ノートブックをインタラクティブに実行する場合**: 作成されたクラスターにノートブックをアタッチし、以下の `job_json['tasks']` に記載された手順で実行してください。
# MAGIC
# MAGIC **前提条件**
# MAGIC 1. このワークスペースでクラスター作成権限が必要です。
# MAGIC
# MAGIC 2. 環境にクラスターポリシーが設定されており、自動デプロイに影響する場合は、ワークスペースのクラスターポリシーに従ってクラスターを手動で作成する必要があります。以下の `job_json` 定義には、これらのノートブック群を実行するための設定情報が記載されています。
# MAGIC
# MAGIC **注意事項**
# MAGIC 1. このスクリプトで作成されるパイプライン、ワークフロー、クラスターはユーザー固有ではありません。スクリプトを変更後に再実行すると、他のユーザーの設定もリセットされることに注意してください。
# MAGIC
# MAGIC 2. ジョブ実行が失敗した場合は、アクセラレーターノートブックに記載されているその他の環境依存関係が設定されているか確認してください。アクセラレーターによっては、クラウドインフラの追加設定や認証情報管理のためのシークレット設定が必要な場合があります。

# COMMAND ----------

# DBTITLE 0,ユーティリティパッケージのインストール
# MAGIC %pip install git+https://github.com/databricks-academy/dbacademy@v1.0.13 git+https://github.com/databricks-industry-solutions/notebook-solution-companion@safe-print-html --quiet --disable-pip-version-check
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from solacc.companion import NotebookSolutionCompanion
nsc = NotebookSolutionCompanion()

# COMMAND ----------

job_json = {
        "timeout_seconds": 28800,
        "max_concurrent_runs": 1,
        "tags": {
            "usage": "solacc_testing",
            "group": "SOLACC"
        },
        "tasks": [
            {
                "job_cluster_key": "causal_cluster",
                "notebook_task": {
                    "notebook_path": f"00_intro"
                },
                "task_key": "00_intro",
                "libraries": [
                  {
                      "pypi": {
                          "package": "networkx==2.8.8" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "causal-learn==0.1.3" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "dowhy==0.10" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "econml==0.14.0" 
                      }
                  }
              ]
            },
            {
                "job_cluster_key": "causal_cluster",
                "notebook_task": {
                    "notebook_path": f"01_causal_discovery"
                },
                "task_key": "01_causal_discovery",
                "depends_on": [
                    {
                        "task_key": "00_intro"
                    }
                ],
                "libraries": [
                  {
                      "pypi": {
                          "package": "networkx==2.8.8" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "causal-learn==0.1.3" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "dowhy==0.10" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "econml==0.14.0" 
                      }
                  }
              ]
            },
            {
                "job_cluster_key": "causal_cluster",
                "notebook_task": {
                    "notebook_path": f"02_identification_estimation"
                },
                "task_key": "02_identification_estimation",
                "depends_on": [
                    {
                        "task_key": "01_causal_discovery"
                    }
                ],
                "libraries": [
                  {
                      "pypi": {
                          "package": "networkx==2.8.8" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "causal-learn==0.1.3" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "dowhy==0.10" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "econml==0.14.0" 
                      }
                  }
              ]
            },
            {
                "job_cluster_key": "causal_cluster",
                "notebook_task": {
                    "notebook_path": f"03_promotional_offer_recommender"
                },
                "task_key": "03_promotional_offer_recommender",
                "depends_on": [
                    {
                        "task_key": "02_identification_estimation"
                    }
                ],
                "libraries": [
                  {
                      "pypi": {
                          "package": "networkx==2.8.8" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "causal-learn==0.1.3" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "dowhy==0.10" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "econml==0.14.0" 
                      }
                  }
              ]
            },
            {
                "job_cluster_key": "causal_cluster",
                "notebook_task": {
                    "notebook_path": f"04_refutation"
                },
                "task_key": "04_refute",
                "depends_on": [
                    {
                        "task_key": "03_promotional_offer_recommender"
                    }
                ],
                "libraries": [
                  {
                      "pypi": {
                          "package": "networkx==2.8.8" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "causal-learn==0.1.3" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "dowhy==0.10" 
                      }
                  },
                  {
                      "pypi": {
                          "package": "econml==0.14.0" 
                      }
                  }
              ]
            }
        ],
        "job_clusters": [
            {
                "job_cluster_key": "causal_cluster",
                "new_cluster": {
                    "spark_version": "14.3.x-cpu-ml-scala2.12",
                    "num_workers": 0,
                    "spark_conf": {
                        "spark.master": "local[*, 4]",
                        "spark.databricks.cluster.profile": "singleNode"
                    },
                    "custom_tags": {
                        "ResourceClass": "SingleNode"
                    },
                    "node_type_id": {"AWS": "i3.8xlarge", "MSA": "Standard_E32_v3", "GCP": "n1-highmem-32"},
                    "data_security_mode": "SINGLE_USER",
                }
            }
        ]
    }

# COMMAND ----------

# DBTITLE 1,ジョブとクラスターのデプロイ
dbutils.widgets.dropdown("run_job", "False", ["True", "False"])
run_job = dbutils.widgets.get("run_job") == "False"
nsc.deploy_compute(job_json, run_job=run_job)

# COMMAND ----------


