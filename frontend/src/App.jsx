import { lazy, Suspense } from 'react';
import { ConfigProvider, theme } from 'antd';
import { BrowserRouter, Routes, Route } from 'react-router-dom';
import './App.css';

const Home = lazy(() => import('./pages/Home'));
const CoinDetail = lazy(() => import('./pages/CoinDetail'));

function App() {
  return (
    <ConfigProvider theme={{ algorithm: theme.darkAlgorithm, token: { colorPrimary: '#00b985' } }}>
    <BrowserRouter>
      <Suspense fallback={null}>
        <Routes>
          <Route path="/" element={<Home />} />
          <Route path="/coin/:symbol" element={<CoinDetail />} />
        </Routes>
      </Suspense>
    </BrowserRouter>
    </ConfigProvider>
  );
}

export default App;
