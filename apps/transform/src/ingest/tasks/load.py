from ingest.execution import TaskExecution, TaskResult


def load(execution: TaskExecution):
    context = execution.context

    @execution.step(step_id="write_dataframe")
    def write_dataframe(runtime_state, cfg):
        df = runtime_state["dataframe"]

        target_config = cfg["target"]

        table_name = target_config["table"]
        pipeline_id = (context.workflow_id,)
        run_id = (context.run_id,)

        if df.isStreaming:
            checkpoint_location = target_config.get("checkpoint_location")

            if not checkpoint_location:
                raise ValueError("checkpoint_location is required for streaming loads.")

            query = (
                df.writeStream.format("delta")
                .outputMode("append")
                .option("checkpointLocation", checkpoint_location)
                .trigger(availableNow=True)
                .toTable(table_name)
            )

            query.awaitTermination()
            return query

        (
            df.write.format("delta")
            .mode("append")
            .option("txnAppId", f"{pipeline_id}:{run_id}")
            .option("txnVersion", 0)
            .saveAsTable(table_name)
        )

        return TaskResult(
            values={
                "loaded_table": target_config["table"],
            }
        )
