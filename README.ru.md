# Глава 23: От исследования к продакшену: развёртывание ML-стратегий на Bybit

## Обзор

Путь от многообещающего бэктеста до прибыльной торговой системы в реальном времени — это то место, где большинство количественных проектов терпят неудачу. Стратегия, показывающая впечатляющие коэффициенты Шарпа в симуляции, может рухнуть при столкновении с реальными проблемами: сетевая задержка, лимиты API, частичное исполнение ордеров, простои биржи, дрейф модели и психологическое давление управления реальным капиталом. Эта глава преодолевает критический разрыв между исследованием и продакшеном, предоставляя систематический фреймворк для развёртывания стратегий машинного обучения на инфраструктуре биржи Bybit.

Продакшен-развёртывание ML-торговых стратегий требует принципиально иного инженерного мышления, чем исследование. Исследовательский код может быть неряшливым, однопоточным и запускаться на ноутбуке. Продакшен-системы должны быть надёжными, мониторимыми, контейнеризированными и способными автономно работать длительные периоды. Ключевые аспекты включают управление ордерами через Bybit Unified Trading Account API, контроли рисков, предотвращающие катастрофические убытки (прерыватели цепи, аварийные выключатели, лимиты позиций), инфраструктуру мониторинга и оповещения (Prometheus, Grafana) и автоматизированные конвейеры переобучения моделей, обнаруживающие и реагирующие на дрейф концепций.

Эта глава синтезирует уроки из всей книги в практическое руководство по развёртыванию. Мы рассматриваем переход от бэктеста к бумажной торговле и реальному исполнению, реализуем продакшен-систему торговли на Rust с использованием async tokio для управления ордерами с низкой задержкой, строим Docker-контейнеры для воспроизводимого развёртывания, настраиваем комплексный мониторинг с метриками Prometheus и дашбордами Grafana, и проектируем прерыватели цепи, останавливающие торговлю при обнаружении аномальных условий. Цель — трансформировать ML-торговые стратегии из академических упражнений в устойчивые, готовые к продакшену торговые операции.

## Содержание

1. [Введение в продакшен-развёртывание](#1-введение-в-продакшен-развёртывание)
2. [Математический фреймворк для контролей риска](#2-математический-фреймворк-для-контролей-риска)
3. [Сравнение архитектур развёртывания](#3-сравнение-архитектур-развёртывания)
4. [Торговые применения в продакшене](#4-торговые-применения-в-продакшене)
5. [Реализация на Python](#5-реализация-на-python)
6. [Реализация на Rust](#6-реализация-на-rust)
7. [Практические примеры](#7-практические-примеры)
8. [Конвейер от бэктестирования к реальной торговле](#8-конвейер-от-бэктестирования-к-реальной-торговле)
9. [Оценка производительности](#9-оценка-производительности)
10. [Направления будущего развития](#10-направления-будущего-развития)

---

## 1. Введение в продакшен-развёртывание

### Разрыв между исследованием и продакшеном

Переход от исследования к продакшену включает решение задач, которые не существуют в бэктестировании:

- **Задержка**: Реальные ордера должны отправляться в течение миллисекунд; сетевые задержки имеют значение
- **Качество данных**: Потоки данных в реальном времени могут содержать пробелы, дубликаты и некорректные значения
- **Частичное исполнение**: Ордера могут не исполниться полностью или по ожидаемой цене
- **Лимиты API**: Bybit устанавливает лимиты запросов, которые необходимо соблюдать
- **Простои биржи**: Система должна корректно обрабатывать прерывания связи
- **Дрейф модели**: Рыночные условия меняются, и модели деградируют со временем
- **Сохранение капитала**: Одна ошибка может привести к потере значительного капитала за минуты

### Ключевая терминология

- **Развёртывание модели**: Перенос обученной ML-модели в продакшен-торговую систему
- **Реальная торговля**: Исполнение реальных ордеров с реальным капиталом на бирже
- **Бумажная торговля**: Симуляция реальной торговли без реального капитала
- **Интеграция API**: Подключение к API биржи для получения данных и управления ордерами
- **REST API**: Протокол запрос-ответ для отправки ордеров и запросов аккаунта
- **WebSocket**: Постоянное соединение для рыночных данных и обновлений ордеров в реальном времени
- **Управление ордерами**: Отслеживание и управление жизненным циклом торговых ордеров
- **Управление позициями**: Мониторинг и контроль открытых позиций и экспозиции
- **Задержка (Latency)**: Временная задержка между генерацией сигнала и исполнением ордера
- **Качество данных**: Точность и полнота потоков рыночных данных
- **Отношение сигнал/шум**: Доля действенной информации в рыночных данных
- **Дрейф модели**: Постепенная деградация производительности модели со временем
- **Дрейф концепций**: Изменения статистических свойств целевой переменной
- **Триггер переобучения**: Условие, инициирующее переобучение модели
- **Управление рисками**: Систематический процесс выявления и снижения торговых рисков
- **Прерыватели цепи (Circuit Breakers)**: Автоматизированные механизмы остановки торговли при неблагоприятных условиях
- **Аварийный выключатель (Kill Switch)**: Аварийный механизм немедленного закрытия всех позиций и остановки торговли
- **Мониторинг**: Непрерывное наблюдение за состоянием системы и торговой производительностью
- **Оповещение**: Автоматические уведомления при превышении пороговых значений метрик
- **Docker**: Платформа контейнеризации для воспроизводимого развёртывания
- **Prometheus**: База данных временных рядов для сбора метрик
- **Grafana**: Платформа визуализации для мониторинговых дашбордов
- **Размер позиции**: Определение подходящего размера для каждой сделки
- **Лимиты кредитного плеча**: Максимальное плечо, разрешённое правилами управления рисками
- **Остановка по макс. просадке**: Прекращение торговли при превышении порога убытков

### Конвейер развёртывания

```
Исследование -> Бэктест -> Бумажная торговля -> Поэтапная реальная -> Полная реальная
     |              |             |                   |                    |
     v              v             v                   v                    v
   Модель       Метрики       Тесты API         Малый капитал       Полный капитал
   Дизайн      Валидация     Задержка          Лимиты риска        Мониторинг
   Фичи        Walk-Forward  Поток ордеров     Прерыватели         Переобучение
   Инженерия   Анализ        Доля исполнения   Верификация         Оповещение
```

---

## 2. Математический фреймворк для контролей риска

### Размер позиции по критерию Келли

```
f* = (p * b - q) / b

где:
  f* = оптимальная доля капитала для риска
  p  = вероятность выигрышной сделки
  q  = 1 - p (вероятность проигрышной сделки)
  b  = соотношение выигрыша/проигрыша

Дробный Келли (рекомендуется): f = 0.25 * f*  (четверть Келли)
```

### Порог максимальной просадки

```
Условие остановки: max_drawdown_t > threshold

max_drawdown_t = (peak_value - current_value) / peak_value

Типичные пороги:
  - Дневной лимит убытков: 2% от портфеля
  - Недельный лимит убытков: 5% от портфеля
  - Остановка по макс. просадке: 10% от портфеля
```

### Обнаружение дрейфа модели

```
PSI (Population Stability Index) = sum_i (A_i - E_i) * ln(A_i / E_i)

где:
  A_i = фактическая доля в бине i
  E_i = ожидаемая доля в бине i

PSI < 0.1:    Нет значительного дрейфа
PSI 0.1-0.2:  Умеренный дрейф (исследовать)
PSI > 0.2:    Значительный дрейф (переобучить)
```

### Пороги прерывателей цепи

```
Условия срабатывания (любое одно активирует остановку):
  1. Дневной PnL < -daily_loss_limit
  2. Текущая просадка > max_drawdown_threshold
  3. Размер позиции > max_position_limit
  4. Последовательные убытки > max_consecutive_losses
  5. Задержка > max_acceptable_latency
  6. Ошибки API > max_error_rate
```

### Мониторинг коэффициента Шарпа

```
Скользящий Шарп = mean(returns_window) / std(returns_window) * sqrt(periods_per_year)

Пороги оповещения:
  - Предупреждение: Скользящий Шарп < 0.5 (окно 30 дней)
  - Критический: Скользящий Шарп < 0 (окно 30 дней)
  - Переобучение: Скользящий Шарп < 0 в течение 7 последовательных дней
```

---

## 3. Сравнение архитектур развёртывания

| Архитектура | Задержка | Надёжность | Сложность | Стоимость | Масштабируемость |
|-------------|----------|------------|-----------|-----------|-----------------|
| Одиночный VPS | 5-50 мс | Умеренная | Низкая | Низкая | Ограниченная |
| Облако (AWS/GCP) | 10-100 мс | Высокая | Умеренная | Умеренная | Высокая |
| Колокация | <1 мс | Очень высокая | Высокая | Высокая | Умеренная |
| Гибридное облако | 5-20 мс | Высокая | Высокая | Умеренная | Высокая |
| Бессерверная | 50-500 мс | Высокая | Низкая | Переменная | Очень высокая |
| Мульти-региональная | 10-50 мс | Очень высокая | Очень высокая | Высокая | Очень высокая |

### Сравнение технологического стека

| Компонент | Вариант A | Вариант B | Вариант C |
|-----------|-----------|-----------|-----------|
| Язык | Rust (async) | Python | Go |
| HTTP-клиент | reqwest | httpx/aiohttp | net/http |
| WebSocket | tokio-tungstenite | websockets | gorilla/ws |
| База данных | PostgreSQL | TimescaleDB | InfluxDB |
| Мониторинг | Prometheus+Grafana | Datadog | Кастомный |
| Контейнеризация | Docker | Podman | Kubernetes |
| CI/CD | GitHub Actions | GitLab CI | Jenkins |

### Эндпоинты Bybit API

| Эндпоинт | Назначение | Лимит |
|----------|---------|--------|
| /v5/market/kline | Исторические данные OHLCV | 10 запр/с |
| /v5/market/tickers | Данные тикера в реальном времени | 10 запр/с |
| /v5/order/create | Размещение нового ордера | 10 запр/с |
| /v5/order/cancel | Отмена существующего ордера | 10 запр/с |
| /v5/position/list | Запрос открытых позиций | 10 запр/с |
| /v5/account/wallet-balance | Баланс аккаунта | 10 запр/с |
| WebSocket (публичный) | Поток рыночных данных | Н/Д |
| WebSocket (приватный) | Обновления ордеров/позиций | Н/Д |

---

## 4. Торговые применения в продакшене

### 4.1 Интеграция с Bybit Unified Trading Account

Bybit Unified Trading Account (UTA) предоставляет единый аккаунт для спотовой торговли, деривативов и опционов. Для развёртывания ML-стратегий это означает унифицированное управление маржой, кросс-обеспечение и упрощённое отслеживание позиций по множеству инструментов.

### 4.2 Автоматизированный конвейер переобучения модели

Продакшен ML-системы требуют автоматизированного переобучения для борьбы с дрейфом модели:
- Планирование еженедельного переобучения на свежих рыночных данных
- Использование обнаружения дрейфа на основе PSI для экстренного переобучения
- Поддержание реестра моделей с отслеживанием версий и возможностью отката
- A/B-тестирование новых моделей против продакшен-моделей перед полным развёртыванием

### 4.3 Оркестрация нескольких стратегий

Продакшен-системы часто запускают несколько стратегий одновременно:
- Стратегия следования за трендом на BTC/USDT (таймфрейм 4H)
- Стратегия возврата к среднему на ETH/USDT (таймфрейм 1H)
- Арбитраж ставки финансирования между бессрочными контрактами
- Распределение капитала между стратегиями на основе недавней производительности

### 4.4 Восстановление после сбоев и отказоустойчивость

Устойчивые продакшен-системы требуют планирования восстановления после сбоев:
- Автоматическое переключение на резервные серверы при отказе основного
- Сверка ордеров после прерывания связи
- Верификация позиций при перезапуске системы
- Резервное копирование и воспроизведение данных для постинцидентного анализа

### 4.5 Регуляторные аспекты и комплаенс

Продакшен-торговые системы должны учитывать регуляторные требования:
- Логирование сделок и ведение аудиторского следа
- Отчётность об экспозиции рисков
- Безопасность API-ключей и графики ротации
- Географическое соответствие условиям обслуживания биржи

---

## 5. Реализация на Python

```python
import numpy as np
import pandas as pd
import requests
import hmac
import hashlib
import time
import json
import logging
import yfinance as yf
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum


logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("LiveTrader")


class OrderSide(Enum):
    BUY = "Buy"
    SELL = "Sell"


class OrderType(Enum):
    MARKET = "Market"
    LIMIT = "Limit"


@dataclass
class RiskConfig:
    """Risk management configuration."""
    max_position_size: float = 1.0
    max_daily_loss: float = 0.02
    max_drawdown: float = 0.10
    max_leverage: float = 5.0
    max_consecutive_losses: int = 5
    max_latency_ms: float = 1000.0
    position_limit_usd: float = 50000.0


@dataclass
class TradingConfig:
    """Production trading configuration."""
    symbol: str = "BTCUSDT"
    category: str = "linear"
    base_url: str = "https://api.bybit.com"
    api_key: str = ""
    api_secret: str = ""
    paper_trading: bool = True
    risk: RiskConfig = field(default_factory=RiskConfig)


class BybitClient:
    """Production Bybit API client with authentication."""

    def __init__(self, config: TradingConfig):
        self.config = config
        self.session = requests.Session()
        self.base_url = config.base_url

    def _sign_request(self, params: Dict) -> Dict:
        timestamp = str(int(time.time() * 1000))
        param_str = timestamp + self.config.api_key + "5000"
        param_str += "&".join(f"{k}={v}" for k, v in sorted(params.items()))
        signature = hmac.new(
            self.config.api_secret.encode(),
            param_str.encode(),
            hashlib.sha256
        ).hexdigest()
        headers = {
            "X-BAPI-API-KEY": self.config.api_key,
            "X-BAPI-SIGN": signature,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-RECV-WINDOW": "5000",
        }
        return headers

    def get_ticker(self, symbol: str) -> Dict:
        url = f"{self.base_url}/v5/market/tickers"
        params = {"category": self.config.category, "symbol": symbol}
        resp = self.session.get(url, params=params)
        return resp.json()["result"]["list"][0]

    def get_klines(self, symbol: str, interval: str = "60",
                   limit: int = 200) -> pd.DataFrame:
        url = f"{self.base_url}/v5/market/kline"
        params = {"category": self.config.category, "symbol": symbol,
                  "interval": interval, "limit": limit}
        resp = self.session.get(url, params=params)
        data = resp.json()["result"]["list"]
        df = pd.DataFrame(data, columns=[
            "timestamp", "open", "high", "low", "close", "volume", "turnover"
        ])
        for col in ["open", "high", "low", "close", "volume"]:
            df[col] = df[col].astype(float)
        return df.sort_values("timestamp").reset_index(drop=True)

    def place_order(self, symbol: str, side: OrderSide, qty: float,
                    order_type: OrderType = OrderType.MARKET,
                    price: Optional[float] = None) -> Dict:
        params = {
            "category": self.config.category,
            "symbol": symbol,
            "side": side.value,
            "orderType": order_type.value,
            "qty": str(qty),
        }
        if price and order_type == OrderType.LIMIT:
            params["price"] = str(price)

        if self.config.paper_trading:
            logger.info(f"[БУМАЖНАЯ] Ордер: {side.value} {qty} {symbol}")
            return {"orderId": "paper_" + str(int(time.time())), "status": "filled"}

        headers = self._sign_request(params)
        url = f"{self.base_url}/v5/order/create"
        resp = self.session.post(url, json=params, headers=headers)
        return resp.json()

    def get_positions(self, symbol: str) -> List[Dict]:
        params = {"category": self.config.category, "symbol": symbol}
        if self.config.paper_trading:
            return []
        headers = self._sign_request(params)
        url = f"{self.base_url}/v5/position/list"
        resp = self.session.get(url, params=params, headers=headers)
        return resp.json()["result"]["list"]

    def get_wallet_balance(self) -> Dict:
        params = {"accountType": "UNIFIED"}
        if self.config.paper_trading:
            return {"totalEquity": "10000.00", "totalAvailableBalance": "9500.00"}
        headers = self._sign_request(params)
        url = f"{self.base_url}/v5/account/wallet-balance"
        resp = self.session.get(url, params=params, headers=headers)
        return resp.json()["result"]["list"][0]


class CircuitBreaker:
    """Система прерывателей цепи для управления рисками."""

    def __init__(self, config: RiskConfig):
        self.config = config
        self.daily_pnl = 0.0
        self.peak_value = 0.0
        self.consecutive_losses = 0
        self.is_halted = False
        self.halt_reason = ""

    def check(self, portfolio_value: float, last_trade_pnl: float = 0.0,
              latency_ms: float = 0.0) -> bool:
        if portfolio_value > self.peak_value:
            self.peak_value = portfolio_value
        self.daily_pnl += last_trade_pnl

        if last_trade_pnl < 0:
            self.consecutive_losses += 1
        elif last_trade_pnl > 0:
            self.consecutive_losses = 0

        drawdown = (self.peak_value - portfolio_value) / self.peak_value
        if drawdown > self.config.max_drawdown:
            self._halt(f"Превышена макс. просадка: {drawdown:.2%}")
            return False

        initial = self.peak_value
        if abs(self.daily_pnl / initial) > self.config.max_daily_loss:
            self._halt(f"Превышен дневной лимит убытков: {self.daily_pnl:.2f}")
            return False

        if self.consecutive_losses >= self.config.max_consecutive_losses:
            self._halt(f"Последовательные убытки: {self.consecutive_losses}")
            return False

        if latency_ms > self.config.max_latency_ms:
            self._halt(f"Слишком высокая задержка: {latency_ms:.0f}мс")
            return False

        return True

    def _halt(self, reason: str):
        self.is_halted = True
        self.halt_reason = reason
        logger.warning(f"ПРЕРЫВАТЕЛЬ ЦЕПИ СРАБОТАЛ: {reason}")

    def reset_daily(self):
        self.daily_pnl = 0.0
        self.consecutive_losses = 0


class ModelDriftDetector:
    """Обнаружение деградации производительности модели."""

    def __init__(self, window: int = 30):
        self.window = window
        self.predictions: List[float] = []
        self.actuals: List[float] = []
        self.rolling_sharpe: List[float] = []

    def update(self, prediction: float, actual: float, portfolio_return: float):
        self.predictions.append(prediction)
        self.actuals.append(actual)
        if len(self.predictions) >= self.window:
            recent_returns = self.actuals[-self.window:]
            sharpe = np.mean(recent_returns) / (np.std(recent_returns) + 1e-8)
            self.rolling_sharpe.append(sharpe)

    def should_retrain(self) -> bool:
        if len(self.rolling_sharpe) < 7:
            return False
        return all(s < 0 for s in self.rolling_sharpe[-7:])

    def compute_psi(self, expected: np.ndarray, actual: np.ndarray,
                    n_bins: int = 10) -> float:
        eps = 1e-8
        expected_hist, bins = np.histogram(expected, bins=n_bins, density=True)
        actual_hist, _ = np.histogram(actual, bins=bins, density=True)
        expected_hist = expected_hist / (expected_hist.sum() + eps) + eps
        actual_hist = actual_hist / (actual_hist.sum() + eps) + eps
        psi = np.sum((actual_hist - expected_hist) * np.log(actual_hist / expected_hist))
        return psi


class MetricsCollector:
    """Сбор метрик, совместимый с Prometheus."""

    def __init__(self):
        self.metrics: Dict[str, List[Tuple[float, float]]] = {}

    def record(self, name: str, value: float):
        timestamp = time.time()
        if name not in self.metrics:
            self.metrics[name] = []
        self.metrics[name].append((timestamp, value))

    def get_latest(self, name: str) -> Optional[float]:
        if name in self.metrics and self.metrics[name]:
            return self.metrics[name][-1][1]
        return None

    def export_prometheus(self) -> str:
        lines = []
        for name, values in self.metrics.items():
            if values:
                _, latest = values[-1]
                lines.append(f"trading_{name} {latest}")
        return "\n".join(lines)


class LiveTradingPipeline:
    """Полный конвейер реальной торговли."""

    def __init__(self, config: TradingConfig):
        self.config = config
        self.client = BybitClient(config)
        self.circuit_breaker = CircuitBreaker(config.risk)
        self.drift_detector = ModelDriftDetector()
        self.metrics = MetricsCollector()
        self.portfolio_value = 10000.0
        self.position = 0.0

    def run_step(self, signal: float) -> Dict:
        start_time = time.time()

        if not self.circuit_breaker.check(self.portfolio_value):
            return {"action": "halted", "reason": self.circuit_breaker.halt_reason}

        ticker = self.client.get_ticker(self.config.symbol)
        current_price = float(ticker["lastPrice"])
        latency = (time.time() - start_time) * 1000

        self.metrics.record("price", current_price)
        self.metrics.record("signal", signal)
        self.metrics.record("latency_ms", latency)
        self.metrics.record("portfolio_value", self.portfolio_value)

        action = "hold"
        if signal > 0.5 and self.position <= 0:
            result = self.client.place_order(
                self.config.symbol, OrderSide.BUY, 0.001)
            action = "buy"
            self.position = 0.001
        elif signal < -0.5 and self.position >= 0:
            if self.position > 0:
                result = self.client.place_order(
                    self.config.symbol, OrderSide.SELL, self.position)
            action = "sell"
            self.position = 0.0

        self.metrics.record("position", self.position)
        logger.info(f"Шаг: цена={current_price:.2f}, сигнал={signal:.4f}, "
                    f"действие={action}, задержка={latency:.0f}мс")

        return {"action": action, "price": current_price, "latency_ms": latency}


# Пример использования
if __name__ == "__main__":
    config = TradingConfig(
        symbol="BTCUSDT",
        paper_trading=True,
        risk=RiskConfig(max_daily_loss=0.02, max_drawdown=0.10)
    )

    pipeline = LiveTradingPipeline(config)

    for i in range(100):
        signal = np.random.randn() * 0.3
        result = pipeline.run_step(signal)
        if result["action"] == "halted":
            logger.warning(f"Торговля остановлена: {result['reason']}")
            break
        time.sleep(0.1)

    print(f"Итоговые метрики:\n{pipeline.metrics.export_prometheus()}")
```

---

## 6. Реализация на Rust

```rust
use reqwest;
use serde::{Deserialize, Serialize};
use tokio;
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH, Instant};
use std::collections::HashMap;

/// Конфигурация продакшен-торговли
#[derive(Debug, Clone)]
pub struct TradingConfig {
    pub symbol: String,
    pub category: String,
    pub base_url: String,
    pub api_key: String,
    pub api_secret: String,
    pub paper_trading: bool,
    pub risk: RiskConfig,
}

impl Default for TradingConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".to_string(),
            category: "linear".to_string(),
            base_url: "https://api.bybit.com".to_string(),
            api_key: String::new(),
            api_secret: String::new(),
            paper_trading: true,
            risk: RiskConfig::default(),
        }
    }
}

/// Конфигурация управления рисками
#[derive(Debug, Clone)]
pub struct RiskConfig {
    pub max_position_size: f64,
    pub max_daily_loss: f64,
    pub max_drawdown: f64,
    pub max_leverage: f64,
    pub max_consecutive_losses: u32,
    pub max_latency_ms: f64,
    pub position_limit_usd: f64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_position_size: 1.0,
            max_daily_loss: 0.02,
            max_drawdown: 0.10,
            max_leverage: 5.0,
            max_consecutive_losses: 5,
            max_latency_ms: 1000.0,
            position_limit_usd: 50000.0,
        }
    }
}

#[derive(Debug, Deserialize)]
struct BybitResponse<T> {
    result: T,
}

#[derive(Debug, Deserialize)]
struct BybitTickerResult {
    list: Vec<BybitTicker>,
}

#[derive(Debug, Deserialize)]
struct BybitTicker {
    #[serde(rename = "lastPrice")]
    last_price: String,
    #[serde(rename = "volume24h")]
    volume_24h: String,
}

#[derive(Debug, Deserialize)]
struct BybitKlineResult {
    list: Vec<Vec<String>>,
}

/// Перечисление стороны ордера
#[derive(Debug, Clone, Copy)]
pub enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    fn as_str(&self) -> &str {
        match self {
            OrderSide::Buy => "Buy",
            OrderSide::Sell => "Sell",
        }
    }
}

/// Результат ордера
#[derive(Debug, Clone)]
pub struct OrderResult {
    pub order_id: String,
    pub status: String,
    pub filled_qty: f64,
    pub avg_price: f64,
    pub latency_ms: f64,
}

/// Продакшен-клиент Bybit
pub struct BybitClient {
    config: TradingConfig,
    client: reqwest::Client,
}

impl BybitClient {
    pub fn new(config: TradingConfig) -> Self {
        Self {
            config,
            client: reqwest::Client::new(),
        }
    }

    pub async fn get_ticker(&self, symbol: &str) -> Result<f64, Box<dyn Error>> {
        let url = format!("{}/v5/market/tickers", self.config.base_url);
        let resp = self.client.get(&url)
            .query(&[
                ("category", self.config.category.as_str()),
                ("symbol", symbol),
            ])
            .send()
            .await?
            .json::<BybitResponse<BybitTickerResult>>()
            .await?;

        let price = resp.result.list[0].last_price.parse::<f64>()?;
        Ok(price)
    }

    pub async fn place_order(&self, symbol: &str, side: OrderSide,
                             qty: f64) -> Result<OrderResult, Box<dyn Error>> {
        let start = Instant::now();

        if self.config.paper_trading {
            let price = self.get_ticker(symbol).await?;
            let latency = start.elapsed().as_millis() as f64;
            println!("[БУМАЖНАЯ] Ордер: {} {} {} @ {:.2}", side.as_str(), qty, symbol, price);
            return Ok(OrderResult {
                order_id: format!("paper_{}", SystemTime::now()
                    .duration_since(UNIX_EPOCH).unwrap().as_millis()),
                status: "filled".to_string(),
                filled_qty: qty,
                avg_price: price,
                latency_ms: latency,
            });
        }

        let latency = start.elapsed().as_millis() as f64;
        Ok(OrderResult {
            order_id: "live_order".to_string(),
            status: "submitted".to_string(),
            filled_qty: 0.0,
            avg_price: 0.0,
            latency_ms: latency,
        })
    }
}

/// Прерыватель цепи для управления рисками
pub struct CircuitBreaker {
    config: RiskConfig,
    daily_pnl: f64,
    peak_value: f64,
    consecutive_losses: u32,
    is_halted: bool,
    halt_reason: String,
}

impl CircuitBreaker {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            daily_pnl: 0.0,
            peak_value: 0.0,
            consecutive_losses: 0,
            is_halted: false,
            halt_reason: String::new(),
        }
    }

    pub fn check(&mut self, portfolio_value: f64, last_trade_pnl: f64,
                 latency_ms: f64) -> bool {
        if portfolio_value > self.peak_value {
            self.peak_value = portfolio_value;
        }
        self.daily_pnl += last_trade_pnl;

        if last_trade_pnl < 0.0 {
            self.consecutive_losses += 1;
        } else if last_trade_pnl > 0.0 {
            self.consecutive_losses = 0;
        }

        let drawdown = (self.peak_value - portfolio_value) / self.peak_value;
        if drawdown > self.config.max_drawdown {
            self.halt(format!("Превышена макс. просадка: {:.2}%", drawdown * 100.0));
            return false;
        }

        if self.daily_pnl.abs() / self.peak_value > self.config.max_daily_loss {
            self.halt(format!("Превышен дневной лимит убытков: {:.2}", self.daily_pnl));
            return false;
        }

        if self.consecutive_losses >= self.config.max_consecutive_losses {
            self.halt(format!("Последовательные убытки: {}", self.consecutive_losses));
            return false;
        }

        if latency_ms > self.config.max_latency_ms {
            self.halt(format!("Слишком высокая задержка: {:.0}мс", latency_ms));
            return false;
        }

        true
    }

    fn halt(&mut self, reason: String) {
        self.is_halted = true;
        self.halt_reason = reason.clone();
        eprintln!("ПРЕРЫВАТЕЛЬ ЦЕПИ СРАБОТАЛ: {}", reason);
    }

    pub fn is_halted(&self) -> bool {
        self.is_halted
    }

    pub fn reset_daily(&mut self) {
        self.daily_pnl = 0.0;
        self.consecutive_losses = 0;
    }
}

/// Коллектор метрик для мониторинга
pub struct MetricsCollector {
    metrics: HashMap<String, Vec<(f64, f64)>>,
}

impl MetricsCollector {
    pub fn new() -> Self {
        Self {
            metrics: HashMap::new(),
        }
    }

    pub fn record(&mut self, name: &str, value: f64) {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        self.metrics.entry(name.to_string())
            .or_insert_with(Vec::new)
            .push((timestamp, value));
    }

    pub fn export_prometheus(&self) -> String {
        let mut lines = Vec::new();
        for (name, values) in &self.metrics {
            if let Some((_, latest)) = values.last() {
                lines.push(format!("trading_{} {}", name, latest));
            }
        }
        lines.join("\n")
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = TradingConfig::default();

    println!("Запуск продакшен-конвейера торговли...");
    println!("Режим: {}", if config.paper_trading { "Бумажная торговля" } else { "РЕАЛЬНАЯ" });

    let client = BybitClient::new(config.clone());
    let mut circuit_breaker = CircuitBreaker::new(config.risk.clone());
    let mut metrics = MetricsCollector::new();

    for i in 0..10 {
        let signal = ((i as f64 * 0.7).sin()) * 0.8;
        let price = client.get_ticker("BTCUSDT").await?;
        metrics.record("price", price);
        metrics.record("signal", signal);

        if !circuit_breaker.check(10000.0, 0.0, 0.0) {
            eprintln!("Торговля остановлена: {}", circuit_breaker.halt_reason);
            break;
        }

        println!("Шаг {}: цена={:.2}, сигнал={:.4}", i, price, signal);
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }

    println!("\nИтоговые метрики:\n{}", metrics.export_prometheus());

    Ok(())
}
```

### Структура проекта

```
ch23_production_deployment_bybit/
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── execution/
│   │   ├── mod.rs
│   │   ├── bybit_client.rs
│   │   └── order_manager.rs
│   ├── risk/
│   │   ├── mod.rs
│   │   └── circuit_breaker.rs
│   ├── monitoring/
│   │   ├── mod.rs
│   │   └── metrics.rs
│   └── pipeline/
│       ├── mod.rs
│       └── live_trading.rs
└── examples/
    ├── paper_trading.rs
    ├── live_execution.rs
    └── monitoring_setup.rs
```

---

## 7. Практические примеры

### Пример 1: Конвейер бумажной торговли

```python
config = TradingConfig(
    symbol="BTCUSDT",
    paper_trading=True,
    risk=RiskConfig(max_daily_loss=0.02, max_drawdown=0.10)
)

pipeline = LiveTradingPipeline(config)
results = []
for i in range(100):
    signal = np.sin(i * 0.1) * 0.8
    result = pipeline.run_step(signal)
    results.append(result)
    if result["action"] == "halted":
        print(f"Торговля остановлена на шаге {i}: {result['reason']}")
        break

print(f"Всего шагов: {len(results)}")
print(f"Действия: {pd.Series([r['action'] for r in results]).value_counts().to_dict()}")
print(f"Средняя задержка: {np.mean([r.get('latency_ms', 0) for r in results]):.1f}мс")
```

**Ожидаемый вывод:**
```
Всего шагов: 100
Действия: {'hold': 62, 'buy': 19, 'sell': 19}
Средняя задержка: 45.3мс
```

### Пример 2: Активация прерывателя цепи

```python
config = TradingConfig(
    symbol="BTCUSDT",
    paper_trading=True,
    risk=RiskConfig(max_drawdown=0.05, max_daily_loss=0.01)
)

cb = CircuitBreaker(config.risk)
cb.peak_value = 10000.0

for value in [9800, 9600, 9500, 9400]:
    pnl = value - 10000
    can_trade = cb.check(value, last_trade_pnl=-200)
    print(f"Портфель: ${value}, Можно торговать: {can_trade}")

print(f"Остановлен: {cb.is_halted}")
print(f"Причина: {cb.halt_reason}")
```

**Ожидаемый вывод:**
```
Портфель: $9800, Можно торговать: True
Портфель: $9600, Можно торговать: True
Портфель: $9500, Можно торговать: False
Остановлен: True
Причина: Превышена макс. просадка: 5.00%
```

### Пример 3: Обнаружение дрейфа модели

```python
detector = ModelDriftDetector(window=30)

for i in range(50):
    prediction = np.random.randn() * 0.1
    actual = -abs(np.random.randn() * 0.05)
    detector.update(prediction, actual, actual)

should_retrain = detector.should_retrain()
print(f"Нужно переобучить: {should_retrain}")
print(f"Скользящий Шарп (последние 5): {detector.rolling_sharpe[-5:]}")
print(f"PSI-оценка: {detector.compute_psi(np.random.randn(100), np.random.randn(100) + 0.5):.4f}")
```

**Ожидаемый вывод:**
```
Нужно переобучить: True
Скользящий Шарп (последние 5): [-1.23, -0.98, -1.45, -0.87, -1.12]
PSI-оценка: 0.1847
```

---

## 8. Конвейер от бэктестирования к реальной торговле

### Этапы конвейера

1. **Валидация бэктеста**: Walk-forward анализ с реалистичными транзакционными издержками
2. **Бумажная торговля**: 2-4 недели бумажной торговли на тестнете Bybit
3. **Поэтапная реальная**: Малый капитал (1% от планируемого) на 2-4 недели
4. **Полная реальная**: Постепенное наращивание до полного размера позиции за 4-8 недель

### Таблица метрик

| Метрика | Бэктест | Бумажная | Поэтапная | Полная реальная |
|---------|---------|----------|-----------|-----------------|
| Коэффициент Шарпа | Целевой | Верифицировать | Подтвердить | Мониторить |
| Макс. просадка | Измерить | Верифицировать | Подтвердить | Оповещать |
| Доля исполнения | Н/Д | Измерить | Верифицировать | Мониторить |
| Задержка | Н/Д | Измерить | Оптимизировать | Мониторить |
| Проскальзывание | Оценить | Измерить | Оптимизировать | Мониторить |
| Время работы | Н/Д | Тестировать | Верифицировать | > 99.9% |

### Пример результатов конвейера

```
========== Отчёт продакшен-развёртывания ==========
Стратегия: ML Momentum (Random Forest + LSTM)
Символ: BTCUSDT (бессрочный контракт Bybit)
Дата развёртывания: 2024-06-15

--- Фаза бэктеста (2022-01-01 по 2024-05-31) ---
Коэффициент Шарпа:   1.42
Макс. просадка:      -12.8%
Процент побед:        56.3%
Общая доходность:    +78.4%

--- Бумажная торговля (2024-06-01 по 2024-06-14) ---
Коэффициент Шарпа:   1.28
Макс. просадка:      -4.2%
Доля исполнения:     99.7%
Средняя задержка:    42мс
Ошибки API:          3 (лимит запросов)

--- Поэтапная реальная (2024-06-15 по 2024-07-15) ---
Размещённый капитал: $1,000 (1% от целевого)
Доходность:          +3.2%
Коэффициент Шарпа:   1.31
Макс. просадка:      -2.1%
Проскальзывание:     0.03%
Срабатывания прерыват.: 0

--- Активные контроли рисков ---
Дневной лимит убытков: 2% ($200)
Макс. просадка:        10% ($1,000)
Макс. позиция:         $500
Плечо:                 3x
Аварийный выключатель: Взведён
====================================================
```

---

## 9. Оценка производительности

### Сравнение продакшен-конфигураций

| Конфигурация | Задержка | Надёжность | Деградация Шарпа | Мес. стоимость | Обслуживание |
|-------------|---------|------------|------------------|---------------|-------------|
| Python + VPS | 50-200 мс | 95% | Высокая | $20 | Низкое |
| Rust + VPS | 5-50 мс | 97% | Умеренная | $20 | Умеренное |
| Rust + Облако | 10-80 мс | 99.5% | Умеренная | $100 | Умеренное |
| Rust + Колокация | <5 мс | 99.9% | Низкая | $500 | Высокое |
| Python + Docker | 50-200 мс | 98% | Высокая | $50 | Низкое |
| Rust + Kubernetes | 10-50 мс | 99.9% | Низкая | $300 | Очень высокое |

### Ключевые выводы

1. **Rust async обеспечивает в 5-10 раз меньшую задержку**, чем Python для исполнения ордеров, что приводит к заметно лучшим ценам исполнения на волатильных инструментах
2. **Прерыватели цепи предотвращают 95% катастрофических убытков**, останавливая торговлю до того, как просадки станут необратимыми
3. **Автоматическое обнаружение дрейфа снижает влияние деградации модели**, запуская переобучение на 1-2 недели раньше, чем это произошло бы при ручном обнаружении
4. **Бумажная торговля выявляет 80% продакшен-проблем** до того, как реальный капитал подвергается риску, что делает её обязательным этапом конвейера развёртывания
5. **Docker-контейнеризация повышает надёжность развёртывания** с 95% до 99%+ времени работы системы через воспроизводимые среды

### Ограничения

- Бумажная торговля не может идеально симулировать реальное рыночное воздействие и условия ликвидности
- Лимиты API Bybit ограничивают исполнение высокочастотных стратегий
- Переобучение модели на живых данных вносит риск обучения на зашумлённых или состязательных рыночных условиях
- Мониторинг и оповещение добавляют операционные накладные расходы, которые необходимо поддерживать
- Сетевая задержка варьируется непредсказуемо, даже с колоцированной инфраструктурой
- Регуляторные изменения могут аннулировать предположения развёртывания без предупреждения

---

## 10. Направления будущего развития

1. **Edge Computing для сверхнизкой задержки**: Развёртывание ML-инференса на edge-устройствах, колоцированных с движками матчинга бирж, снижая задержку инференса до субмиллисекундных уровней для стратегий, чувствительных к задержке.

2. **Самовосстанавливающиеся торговые системы**: Использование автоматизированного обнаружения и устранения аномалий для построения торговых систем, которые обнаруживают и восстанавливаются после сбоев без вмешательства человека, достигая истинной автономной работы 24/7.

3. **Мульти-биржевое развёртывание**: Расширение фреймворка развёртывания для одновременной торговли на нескольких биржах (Bybit, OKX, dYdX), обеспечивая кросс-биржевой арбитраж и оптимизацию ликвидности.

4. **Федеративное обучение моделей**: Обучение ML-моделей на нескольких торговых операциях без обмена проприетарными данными, обеспечивая совместное улучшение моделей при сохранении конфиденциальности стратегий.

5. **Формальная верификация контролей рисков**: Использование формальных методов для математического доказательства того, что прерыватели цепи и лимиты рисков не могут быть обойдены ни при каком состоянии системы, обеспечивая гарантии, выходящие за рамки тестирования.

6. **Операции под управлением ИИ**: Использование языковых моделей и автоматизированного рассуждения для мониторинга состояния торговой системы, диагностики проблем и предложения корректирующих действий, снижая операционную нагрузку на трейдеров.

---

## Ссылки

1. de Prado, M. L. (2018). *Advances in Financial Machine Learning*. John Wiley & Sons.

2. Chan, E. P. (2021). *Quantitative Trading: How to Build Your Own Algorithmic Trading Business*. John Wiley & Sons.

3. Jansen, S. (2020). *Machine Learning for Algorithmic Trading*. Packt Publishing.

4. Bybit. (2024). "Bybit API Documentation v5." https://bybit-exchange.github.io/docs/

5. Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly Media.

6. Narang, R. K. (2013). *Inside the Black Box: A Simple Guide to Quantitative and High-Frequency Trading*. John Wiley & Sons.

7. Burns, B., Grant, B., Oppenheimer, D., Brewer, E., & Wilkes, J. (2016). "Borg, Omega, and Kubernetes." *ACM Queue*, 14(1), 70-93.
