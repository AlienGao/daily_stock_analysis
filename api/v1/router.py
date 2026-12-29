# -*- coding: utf-8 -*-
"""
===================================
API v1 路由聚合
===================================

职责：
1. 聚合 v1 版本的所有 endpoint 路由
2. 统一添加 /api/v1 前缀
"""

from fastapi import APIRouter
import os

from api.v1.endpoints import (
    agent,
    alerts,
    screening,
    market_sentiment,
    analysis,
    auth,
    backtest,
    broker_recommend,
    data,
    decision_signals,
    discovery,
    factor_backtest,
    health,
    history,
    intelligence,
    portfolio,
    public_fund,
    research,
    stocks,
    system_config,
    usage,
    market,
    nbs_industry,
    sector_phase,
)

# 创建 v1 版本主路由。
# /api/v1 前缀在 api.app 挂载，避免新版 FastAPI 误判子路由 "" 为 empty path。
router = APIRouter()

router.include_router(auth.router, prefix="/auth", tags=["Auth"])
router.include_router(agent.router, prefix="/agent", tags=["Agent"])
router.include_router(analysis.router, prefix="/analysis", tags=["Analysis"])
router.include_router(history.router, prefix="/history", tags=["History"])
router.include_router(stocks.router, prefix="/stocks", tags=["Stocks"])
router.include_router(backtest.router, prefix="/backtest", tags=["Backtest"])
router.include_router(system_config.router, prefix="/system", tags=["SystemConfig"])
router.include_router(usage.router, prefix="/usage", tags=["Usage"])
router.include_router(discovery.router, prefix="/discovery", tags=["Discovery"])

if os.getenv("PORTFOLIO_MODULE_ENABLED", "false").strip().lower() == "true":
    router.include_router(portfolio.router, prefix="/portfolio", tags=["Portfolio"])

router.include_router(broker_recommend.router, prefix="/broker-recommend", tags=["BrokerRecommend"])
router.include_router(public_fund.router, prefix="/public-fund", tags=["PublicFund"])
router.include_router(alerts.router, prefix="/alerts", tags=["Alerts"])
router.include_router(data.router, prefix="/data", tags=["Data"])
router.include_router(research.router, prefix="/research", tags=["Research"])
router.include_router(decision_signals.router, prefix="/decision-signals", tags=["DecisionSignals"])
router.include_router(factor_backtest.router, prefix="/factor-backtest-simple", tags=["FactorBacktestSimple"])
router.include_router(screening.router, prefix="/screening", tags=["Screening"])
router.include_router(market_sentiment.router, prefix="/market-sentiment", tags=["Market Sentiment"])
router.include_router(market.router, prefix="/market", tags=["Market"])
router.include_router(nbs_industry.router, prefix="/nbs-industry", tags=["NBSIndustry"])
router.include_router(sector_phase.router, prefix="/sector-phase", tags=["SectorPhase"])
router.include_router(intelligence.router, prefix="/intelligence", tags=["Intelligence"])
router.include_router(health.router, tags=["Health"])
