FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py chart_research.py external_ensemble.py operations.py xgb_burst.py xgb_reversal.py xgb_entry_research.py xgb_selection.py xgb_selection_seed.json ./
COPY bybit_candle_repair.json ./
COPY rf-forest.js ./
COPY terminal_trials.py xgb_first_hit.py bybit_demo.py bybit_performance.py bybit_live.py recovery_audit.py flow_cloud.py xgb_bonus.py toobit_paper.py smc_learning.py ./
CMD ["python","app.py"]
