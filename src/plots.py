"""Create publication-ready plots and a summary CSV from REAL benchmark results."""
import argparse
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def make_plots(results='results/benchmark.csv'):
    source=Path(results)
    if not source.exists():
        raise FileNotFoundError('No measured results. Run python -m src.benchmark first.')
    df=pd.read_csv(source)
    if df.empty:
        raise ValueError('No experiment measurements found')
    out=source.parent/'graphs'
    out.mkdir(parents=True, exist_ok=True)
    grouped=(df.groupby(['framework','mode','rows'],as_index=False)
             .agg(total_s_mean=('total_s','mean'),total_s_std=('total_s','std'),
                  processing_s_mean=('processing_s','mean'),
                  throughput_mean=('throughput_mb_s','mean'),
                  input_bytes=('input_bytes','mean'),stored_bytes=('stored_bytes','mean'),trials=('trial','nunique')))
    grouped['storage_overhead_pct']=100*(grouped.stored_bytes/grouped.input_bytes-1)
    grouped.to_csv(out/'summary.csv',index=False)
    for metric, ylabel, file in [('total_s_mean','End-to-end time (seconds)','total_time.png'),
                                 ('throughput_mean','Throughput (MB/s)','throughput.png'),
                                 ('storage_overhead_pct','Storage overhead (%)','storage_overhead.png')]:
        fig,ax=plt.subplots(figsize=(8,4.5))
        for (engine,mode), group in grouped.groupby(['framework','mode']):
            group=group.sort_values('rows')
            ax.plot(group.rows/1e6, group[metric], marker='o', label=f'{engine} / {mode}')
        ax.set_xlabel('Records (millions)')
        ax.set_ylabel(ylabel)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(out/file,dpi=180)
        plt.close(fig)
    print(f'Summary and figures saved to: {out}')

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--results',default='results/benchmark.csv')
    a=p.parse_args()
    make_plots(a.results)
