import apiClient from './index';

/* ── 因子调优（FactorTuningPage 专用）──
 * 寻股页与因子回测页已删除，本文件只保留调优页使用的接口。
 */

export type FactorOptimizeRequest = {
  mode: 'intraday' | 'postmarket';
  window?: number;
  normalize?: boolean;
  n_trials?: number;
  auto_apply?: boolean;
};

export type FactorOptimizeProgress = {
  trial: number;
  n_trials: number;
  best_value: number | null;
};

export type FactorOptimizeResult = {
  report_path: string;
  recommendation: Record<string, number>;
  baseline: Record<string, number>;
  applied: boolean;
};

export type FactorOptimizeStatusResponse = {
  task_id: string;
  status: string;
  phase: string;
  progress: FactorOptimizeProgress;
  status_message?: string;
  error?: string;
  result?: FactorOptimizeResult;
};

export type FactorOptimizeHistoryItem = {
  report_path: string;
  timestamp: string;
  mode: string;
  recommendation: Record<string, number>;
  changed_count: number;
  baseline: Record<string, number>;
  applied: boolean;
};

export type FactorOptimizeHistoryResponse = {
  items: FactorOptimizeHistoryItem[];
};

export const discoveryApi = {
  async getFactorWeights(mode: 'intraday' | 'postmarket'): Promise<{
    mode: string;
    weights: Record<string, number>;
    use_pipeline: boolean;
    score_blend_alpha: number;
  }> {
    const resp = await apiClient.get('/api/v1/discovery/factor-weights', { params: { mode } });
    return resp.data;
  },

  async runFactorOptimize(params: FactorOptimizeRequest): Promise<{ task_id: string; status: string }> {
    const resp = await apiClient.post('/api/v1/discovery/factor-backtest/optimize', params);
    return resp.data;
  },

  async applyFactorWeights(mode: string, weights: Record<string, number>, reportPath?: string): Promise<{ status: string; mode: string; updated: number }> {
    const resp = await apiClient.post('/api/v1/discovery/factor-backtest/optimize/apply', {
      mode,
      weights,
      ...(reportPath ? { report_path: reportPath } : {}),
    });
    return resp.data;
  },

  async getFactorOptimizeStatus(taskId: string): Promise<FactorOptimizeStatusResponse> {
    const resp = await apiClient.get('/api/v1/discovery/factor-backtest/optimize/status', {
      params: { task_id: taskId },
    });
    return resp.data;
  },

  async getFactorOptimizeHistory(mode?: 'intraday' | 'postmarket'): Promise<FactorOptimizeHistoryResponse> {
    const resp = await apiClient.get('/api/v1/discovery/factor-backtest/optimize/history', {
      params: mode ? { mode } : {},
    });
    return resp.data;
  },

  async getPipelineConfig(): Promise<{ intraday_pipeline_enabled: boolean | null; postmarket_pipeline_enabled: boolean | null; score_blend_alpha: number | null }> {
    const resp = await apiClient.get('/api/v1/discovery/pipeline-config');
    return resp.data;
  },

  async setPipelineConfig(body: { intraday_pipeline_enabled?: boolean | null; postmarket_pipeline_enabled?: boolean | null; score_blend_alpha?: number | null }): Promise<{ intraday_pipeline_enabled: boolean | null; postmarket_pipeline_enabled: boolean | null; score_blend_alpha: number | null }> {
    const resp = await apiClient.post('/api/v1/discovery/pipeline-config', body);
    return resp.data;
  },
};
