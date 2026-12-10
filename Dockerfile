FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends nodejs libgomp1 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py chart_research.py external_ensemble.py operations.py xgb_burst.py xgb_reversal.py xgb_entry_research.py xgb_selection.py xgb_selection_seed.json ./
COPY bybit_candle_repair.json eth_bybit_seed.json.gz ./
COPY rf-forest.js cvd-ui.js rf_alerts.py rf_cloud_eval.py rf_cloud_archive.json ./
COPY trend_detector.py trend-detector-ui.js ai-follow-ui.js ./
COPY harmonic_detector.py harmonic-detector-ui.js ./
COPY knn_navigator.py knn-navigator-ui.js ./
COPY book_heatmap.py heat_ai.py heat_ai_base.txt heat_ai_base.json heatmap-page.html ./
COPY terminal_trials.py xgb_first_hit.py bybit_demo.py bybit_performance.py bybit_live.py recovery_audit.py flow_cloud.py xgb_bonus.py toobit_paper.py smc_learning.py ./
CMD ["python","app.py"]
