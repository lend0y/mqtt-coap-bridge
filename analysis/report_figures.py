"""Grafik ringkas untuk laporan (R1 dan R2 berdampingan).

    python analysis/report_figures.py data
"""
import sys
import pandas as pd, numpy as np, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
m=pd.read_csv(sys.argv[1]+'/summary/summary_minutes.csv')
r=pd.read_csv(sys.argv[1]+'/summary/summary_runs.csv')
cmap=LinearSegmentedColormap.from_list('b',['#84b9f3','#257de0','#0e3d7e'])
plt.rcParams.update({'font.size':8,'axes.spines.top':False,'axes.spines.right':False,'axes.titlesize':8.5,'legend.fontsize':7})
def combo(col,ylabel,fname,scale=1,fmt=None):
    fig,ax=plt.subplots(1,2,figsize=(7.2,2.9))
    for a,sc,t in zip(ax,['R1','R2'],['R1: MQTT ke CoAP','R2: CoAP ke MQTT']):
        d=m[m.run_id.str.startswith(sc)]
        for i,(rid,g) in enumerate(d.groupby('run_id')):
            rate=int(r.loc[r.run_id==rid,'rate'].iloc[0])
            a.plot(g.minute,g[col]*scale,'-o',ms=2.8,lw=1.2,color=cmap(i/9),label=f'{rate}/mnt')
        a.set_title(t,loc='left'); a.set_xlabel('menit ke-'); a.set_xticks(range(1,11)); a.grid(axis='y',color='#e8e8e8',lw=.6)
        a.set_ylabel(ylabel)
    h,l=ax[0].get_legend_handles_labels()
    fig.legend(h,l,loc='lower center',ncol=10,frameon=False,title='laju pengulangan (pesan/menit)',title_fontsize=7,columnspacing=1.0,handlelength=1.4)
    fig.tight_layout(rect=(0,0.13,1,1)); fig.savefig(fname,dpi=220); plt.close(fig)
combo('e2e_mean_s','delay (ms)',sys.argv[1]+'/figures/report_e2e.png',1000)
combo('conv_mean_s','delay (ms)',sys.argv[1]+'/figures/report_conv.png',1000)
combo('cpu_mean_pct','CPU (%)',sys.argv[1]+'/figures/report_cpu.png')
# success
r1=r[r.scenario=='R1']; r2=r[r.scenario=='R2']; B,O,G='#257de0','#f47230','#8a8a8a'
fig,ax=plt.subplots(1,2,figsize=(7.2,2.7))
a=ax[0]; a.axvline(60,color=G,lw=.8,ls='--'); a.text(61.5,63,'laju polling\n1 pesan/detik',color='#555',fontsize=7)
a.plot(r1.rate,r1.success_pct,'-o',color=B,lw=1.6,ms=4,label='R1 MQTT ke CoAP'); a.plot(r2.rate,r2.success_pct,'-o',color=O,lw=1.6,ms=4,label='R2 CoAP ke MQTT')
a.set_ylim(50,104); a.set_xticks(range(10,101,10)); a.set_xlabel('laju (pesan/menit)'); a.set_ylabel('keberhasilan (%)'); a.grid(axis='y',color='#e8e8e8',lw=.6); a.legend(frameon=False,loc='lower left')
a.set_title('(a) Keberhasilan konversi',loc='left')
b=ax[1]; b.plot(r2.rate,r2.n_sent,'-o',color=G,lw=1.6,ms=4,label='dikirim'); b.plot(r2.rate,r2.n_received,'-o',color=O,lw=1.6,ms=4,label='diterima subscriber')
b.axhline(600,color='#555',lw=.8,ls=':'); b.text(10,625,'~600 GET dalam 600 s',fontsize=7,color='#555')
b.set_xticks(range(10,101,10)); b.set_xlabel('laju (pesan/menit)'); b.set_ylabel('pesan per run'); b.grid(axis='y',color='#e8e8e8',lw=.6); b.legend(frameon=False,loc='upper left',bbox_to_anchor=(0,.9))
b.set_title('(b) R2: dikirim vs diterima',loc='left')
fig.tight_layout(); fig.savefig(sys.argv[1]+'/figures/report_success.png',dpi=220)
