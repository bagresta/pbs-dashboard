# pbs-dashboard

A second copy of the PBS pricing dashboard. It holds no data: it reads `combined_df_slim.csv.gz` from
[pbs-pricing](https://github.com/bagresta/pbs-pricing), which updates itself, and fetches a fresh copy once a day.

`pbs_dashboard.py` is the same as the one in pbs-pricing apart from the `CLOUD_URL` line.
