python -m benchmark.bench load \
  --deployment YOUR_DEPLOYMENT \
  --rate 1000 --shape custom \
  --context-tokens 8000 --max-tokens 50 \
  --retry exponential --duration 120 \
  --api-version 2024-10-21 \
  https://YOUR-RESOURCE.openai.azure.com
