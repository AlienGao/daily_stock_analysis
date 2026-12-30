import type React from 'react';
import { lazy, useEffect, useMemo } from 'react';
import {
  Navigate,
  createBrowserRouter,
  useLocation,
  RouterProvider,
} from 'react-router-dom';
import { ApiErrorAlert, Shell } from './components/common';
import {
  PageLoadingFallback,
  RouteOutletBoundary,
  StandaloneRouteBoundary,
} from './components/layout/RouteBoundary';
import { AuthProvider, useAuth } from './contexts/AuthContext';
import { UiLanguageProvider, useUiLanguage } from './contexts/UiLanguageContext';
import { useAgentChatStore } from './stores/agentChatStore';
import { resolveLoginRedirect } from './utils/loginRedirect';
import './App.css';

const HomePage = lazy(() => import('./pages/HomePage'));
const SettingsPage = lazy(() => import('./pages/SettingsPage'));
const LoginPage = lazy(() => import('./pages/LoginPage'));
const NotFoundPage = lazy(() => import('./pages/NotFoundPage'));
const ChatPage = lazy(() => import('./pages/ChatPage'));
const FactorTuningPage = lazy(() => import('./pages/FactorTuningPage'));
const LightGBMPage = lazy(() => import('./pages/LightGBMPage'));
const BrokerRecommendPage = lazy(() => import('./pages/BrokerRecommendPage'));
const MacroPage = lazy(() => import('./pages/MacroPage'));
const PublicFundPage = lazy(() => import('./pages/PublicFundPage'));
const InstitutionSurveyPage = lazy(() => import('./pages/InstitutionSurveyPage'));
const HfqNewHighPage = lazy(() => import('./pages/HfqNewHighPage'));
const EtfNewHighPage = lazy(() => import('./pages/EtfNewHighPage'));
const ShortTermPage = lazy(() => import('./pages/ShortTermPage'));
const HkMonitorPage = lazy(() => import('./pages/HkMonitorPage'));
const MarketOverlayPage = lazy(() => import('./pages/MarketOverlayPage'));
const SimpleFactorBacktestPage = lazy(() => import('./pages/SimpleFactorBacktestPage'));
const PortfolioPage = lazy(() => import('./pages/PortfolioPage'));
const DecisionSignalsPage = lazy(() => import('./pages/DecisionSignalsPage'));
const AlertsPage = lazy(() => import('./pages/AlertsPage'));
const TokenUsagePage = lazy(() => import('./pages/TokenUsagePage'));
const BacktestPage = lazy(() => import('./pages/BacktestPage'));
const StockScreeningPage = lazy(() => import('./pages/StockScreeningPage'));
const DataCenterPage = lazy(() => import('./pages/DataCenterPage'));

const AppContent: React.FC = () => {
  const location = useLocation();
  const { authEnabled, loggedIn, isLoading, loadError, refreshStatus } = useAuth();
  const { t } = useUiLanguage();

  useEffect(() => {
    useAgentChatStore.getState().setCurrentRoute(location.pathname);
  }, [location.pathname]);

  if (isLoading) {
    return <PageLoadingFallback />;
  }

  if (loadError) {
    return (
      <div className="flex min-h-screen flex-col items-center justify-center gap-4 bg-base px-4">
        <div className="w-full max-w-lg">
          <ApiErrorAlert error={loadError} />
        </div>
        <button
          type="button"
          className="btn-primary"
          onClick={() => void refreshStatus()}
        >
          {t('common.retry')}
        </button>
      </div>
    );
  }

  if (authEnabled && !loggedIn) {
    if (location.pathname === '/login') {
      return (
        <StandaloneRouteBoundary>
          <LoginPage />
        </StandaloneRouteBoundary>
      );
    }
    const redirect = encodeURIComponent(location.pathname + location.search + location.hash);
    return <Navigate to={`/login?redirect=${redirect}`} replace />;
  }

  if (location.pathname === '/login') {
    // Auth refresh may render this boundary before LoginPage's submit resolves.
    // Both paths must choose the same validated destination.
    const redirect = resolveLoginRedirect(new URLSearchParams(location.search).get('redirect'));
    return <Navigate to={redirect} replace />;
  }

  return (
    <Shell>
      <RouteOutletBoundary />
    </Shell>
  );
};

const routeChildren = [
  { path: '/', element: <HomePage /> },
  { path: '/chat', element: <ChatPage /> },
  { path: '/simple-factor-backtest', element: <SimpleFactorBacktestPage /> },
  { path: '/factor-tuning', element: <FactorTuningPage /> },
  { path: '/lgb', element: <LightGBMPage /> },
  { path: '/screening', element: <StockScreeningPage /> },
  { path: '/broker-recommend', element: <BrokerRecommendPage /> },
  { path: '/macro', element: <MacroPage /> },
  { path: '/industry-finance', element: <Navigate to="/macro" replace /> },
  { path: '/public-fund', element: <PublicFundPage /> },
  { path: '/institution-survey', element: <InstitutionSurveyPage /> },
  { path: '/new-highs', element: <HfqNewHighPage /> },
  { path: '/etf-new-highs', element: <EtfNewHighPage /> },
  { path: '/market-overlay', element: <MarketOverlayPage /> },
  { path: '/short-term', element: <ShortTermPage /> },
  { path: '/hk-monitor', element: <HkMonitorPage /> },
  { path: '/portfolio', element: <PortfolioPage /> },
  { path: '/decision-signals', element: <DecisionSignalsPage /> },
  { path: '/data', element: <DataCenterPage /> },
  { path: '/backtest', element: <BacktestPage /> },
  { path: '/alerts', element: <AlertsPage /> },
  { path: '/usage', element: <TokenUsagePage /> },
  { path: '/settings', element: <SettingsPage /> },
  { path: '*', element: <NotFoundPage /> },
];

const App: React.FC = () => {
  // Construct the data router lazily on first mount. `createBrowserRouter`
  // reads `window.location` at construction time, so for it to honour the
  // current URL (especially under tests that `window.history.pushState(...)`
  // before rendering, and to react when navigating the same module instance
  // across different entry URLs) it must be built inside the React tree, not
  // at module import time.
  const router = useMemo(
    () =>
      createBrowserRouter([
        {
          element: <AppContent />,
          children: routeChildren,
        },
      ]),
    [],
  );

  return (
    <UiLanguageProvider>
      <AuthProvider>
        <RouterProvider router={router} />
      </AuthProvider>
    </UiLanguageProvider>
  );
};

export default App;
