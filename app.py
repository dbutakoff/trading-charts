from flask import Flask, jsonify, request, send_from_directory
import requests
import sqlite3
import time
import threading
import json
import websocket
from datetime import datetime, timedelta

app = Flask(__name__)

# Конфигурация
ALOR_TOKEN = "ваш_токен_здесь"  # Вставь свой токен от Алор
SYMBOLS = ["SBER", "GAZP", "LKOH", "ROSN", "VTBR", "MX", "RTS", "Si"]
TIMEFRAMES = {
    "1м": 60,
    "5м": 300,
    "1ч": 3600,
    "4ч": 14400,
    "1д": 86400
}

# Инициализация базы данных
def init_db():
    conn = sqlite3.connect('trades.db')
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT,
            entry_price REAL,
            exit_price REAL,
            direction TEXT,
            entry_time TEXT,
            exit_time TEXT,
            quantity INTEGER,
            result REAL,
            note TEXT
        )
    ''')
    conn.commit()
    conn.close()

init_db()

# Кэш для дельты (в памяти, сбрасывается при рестарте)
delta_cache = {symbol: {"tf_5m": {}} for symbol in SYMBOLS}
ws_connected = False
ws_last_error = None
ws_trades_count = 0

# WebSocket клиент для получения ленты сделок в реальном времени
def on_ws_message(ws, message):
    global ws_trades_count
    try:
        data = json.loads(message)
        
        # Обработка сообщений от WebSocket
        if data.get("opcode") == "TradesGetAndSubscribe":
            # Подписка подтверждена
            return
            
        # Обработка сделок
        if "trades" in data:
            for trade in data["trades"]:
                process_trade(trade)
                
        # Обработка одиночной сделки
        if "timestamp" in data and "price" in data:
            process_trade(data)
            
    except Exception as e:
        print(f"Ошибка обработки WS сообщения: {e}")

def process_trade(trade):
    global ws_trades_count
    try:
        symbol = trade.get("symbol")
        if not symbol or symbol not in SYMBOLS:
            return
            
        price = float(trade.get("price", 0))
        quantity = int(trade.get("quantity", 0))
        side = trade.get("side", "buy")  # buy или sell
        timestamp = trade.get("timestamp", time.time())
        
        # Конвертируем timestamp в формат datetime
        if isinstance(timestamp, (int, float)):
            if timestamp > 1e12:  # миллисекунды
                timestamp = timestamp / 1000
            trade_time = datetime.fromtimestamp(timestamp)
        else:
            trade_time = datetime.now()
        
        # Определяем знак дельты
        delta = quantity if side == "buy" else -quantity
        
        # Округляем время до 5-минутного бара
        bar_time = trade_time.replace(second=0, microsecond=0)
        bar_time = bar_time.replace(minute=(bar_time.minute // 5) * 5)
        bar_key = bar_time.strftime("%Y-%m-%d %H:%M")
        
        # Обновляем кэш
        if symbol in delta_cache:
            tf_5m = delta_cache[symbol]["tf_5m"]
            if bar_key in tf_5m:
                tf_5m[bar_key]["delta"] += delta
                tf_5m[bar_key]["volume"] += quantity
                tf_5m[bar_key]["buy_volume"] += quantity if side == "buy" else 0
                tf_5m[bar_key]["sell_volume"] += quantity if side == "sell" else 0
            else:
                tf_5m[bar_key] = {
                    "delta": delta,
                    "volume": quantity,
                    "buy_volume": quantity if side == "buy" else 0,
                    "sell_volume": quantity if side == "sell" else 0
                }
        
        ws_trades_count += 1
        
    except Exception as e:
        print(f"Ошибка обработки сделки: {e}")

def on_ws_error(ws, error):
    global ws_last_error, ws_connected
    ws_last_error = str(error)
    ws_connected = False
    print(f"WebSocket ошибка: {error}")
    # Попытка переподключения
    time.sleep(5)
    start_websocket()

def on_ws_close(ws, close_status_code, close_msg):
    global ws_connected
    ws_connected = False
    print(f"WebSocket закрыт: {close_status_code}")
    # Попытка переподключения
    time.sleep(5)
    start_websocket()

def on_ws_open(ws):
    global ws_connected
    ws_connected = True
    print("WebSocket подключен")
    
    # Подписываемся на все символы
    for symbol in SYMBOLS:
        subscribe_msg = {
            "opcode": "TradesGetAndSubscribe",
            "code": symbol,
            "exchange": "MOEX",
            "depth": 10
        }
        ws.send(json.dumps(subscribe_msg))

def start_websocket():
    """Запуск WebSocket клиента в отдельном потоке"""
    ws_url = f"wss://api.alor.ru/ws?token={ALOR_TOKEN}"
    
    ws = websocket.WebSocketApp(
        ws_url,
        on_open=on_ws_open,
        on_message=on_ws_message,
        on_error=on_ws_error,
        on_close=on_ws_close
    )
    
    # Запуск в отдельном потоке
    ws_thread = threading.Thread(target=ws.run_forever)
    ws_thread.daemon = True
    ws_thread.start()

# Запускаем WebSocket при старте приложения
start_websocket()

# Получение исторических данных через REST API
def get_candles(symbol, tf_seconds, from_time=None, to_time=None):
    """Получение свечей через Alor REST API"""
    if from_time is None:
        from_time = int(time.time()) - 86400 * 30  # Последние 30 дней
    if to_time is None:
        to_time = int(time.time())
    
    url = f"https://api.alor.ru/md/v2/history"
    params = {
        "exchange": "MOEX",
        "code": symbol,
        "tf": tf_seconds,
        "from": from_time,
        "to": to_time
    }
    headers = {
        "Authorization": f"Bearer {ALOR_TOKEN}"
    }
    
    try:
        response = requests.get(url, params=params, headers=headers, timeout=10)
        response.raise_for_status()
        data = response.json()
        
        # Обработка ответа
        if isinstance(data, dict) and "history" in data:
            candles = []
            for item in data["history"]:
                candle = {
                    "time": datetime.fromtimestamp(item["time"]).strftime("%Y-%m-%d %H:%M"),
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"]),
                    "volume": int(item["volume"])
                }
                candles.append(candle)
            return candles
        return []
        
    except Exception as e:
        print(f"Ошибка получения свечей: {e}")
        return []

# API endpoints
@app.route('/')
def index():
    return send_from_directory('.', 'index.html')

@app.route('/api/candles')
def api_candles():
    symbol = request.args.get('symbol', 'SBER')
    tf_name = request.args.get('tf', '5м')
    tf_seconds = TIMEFRAMES.get(tf_name, 300)
    
    candles = get_candles(symbol, tf_seconds)
    return jsonify(candles)

@app.route('/api/delta')
def api_delta():
    symbol = request.args.get('symbol', 'SBER')
    tf = request.args.get('tf', '5м')
    
    if tf == "5м" and symbol in delta_cache:
        # Возвращаем дельту из кэша (в реальном времени)
        tf_5m = delta_cache[symbol]["tf_5m"]
        
        # Преобразуем в список и сортируем по времени
        delta_list = []
        for time_key, data in sorted(tf_5m.items()):
            delta_list.append({
                "time": time_key,
                "delta": data["delta"],
                "volume": data["volume"],
                "buy_volume": data["buy_volume"],
                "sell_volume": data["sell_volume"]
            })
        
        # Возвращаем последние 100 баров
        return jsonify(delta_list[-100:])
    
    # Для других таймфреймов можно добавить расчет из истории
    return jsonify([])

@app.route('/api/status')
def api_status():
    """Статус WebSocket соединения"""
    return jsonify({
        "ws_connected": ws_connected,
        "ws_trades_count": ws_trades_count,
        "ws_last_error": ws_last_error,
        "symbols": SYMBOLS
    })

@app.route('/api/trades', methods=['GET'])
def get_trades():
    conn = sqlite3.connect('trades.db')
    c = conn.cursor()
    c.execute('SELECT * FROM trades ORDER BY id DESC LIMIT 100')
    trades = c.fetchall()
    conn.close()
    
    result = []
    for trade in trades:
        result.append({
            "id": trade[0],
            "symbol": trade[1],
            "entry_price": trade[2],
            "exit_price": trade[3],
            "direction": trade[4],
            "entry_time": trade[5],
            "exit_time": trade[6],
            "quantity": trade[7],
            "result": trade[8],
            "note": trade[9]
        })
    
    return jsonify(result)

@app.route('/api/trades', methods=['POST'])
def add_trade():
    data = request.json
    
    conn = sqlite3.connect('trades.db')
    c = conn.cursor()
    c.execute('''
        INSERT INTO trades 
        (symbol, entry_price, exit_price, direction, entry_time, exit_time, quantity, result, note)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    ''', (
        data['symbol'],
        data.get('entry_price'),
        data.get('exit_price'),
        data['direction'],
        data['entry_time'],
        data.get('exit_time'),
        data.get('quantity'),
        data.get('result'),
        data.get('note', '')
    ))
    conn.commit()
    trade_id = c.lastrowid
    conn.close()
    
    return jsonify({"id": trade_id, "status": "success"})

@app.route('/api/trades/<int:trade_id>', methods=['DELETE'])
def delete_trade(trade_id):
    conn = sqlite3.connect('trades.db')
    c = conn.cursor()
    c.execute('DELETE FROM trades WHERE id = ?', (trade_id,))
    conn.commit()
    conn.close()
    
    return jsonify({"status": "success"})

@app.route('/api/stats')
def api_stats():
    conn = sqlite3.connect('trades.db')
    c = conn.cursor()
    
    # Общая статистика
    c.execute('SELECT COUNT(*) FROM trades')
    total_trades = c.fetchone()[0]
    
    c.execute('SELECT SUM(result) FROM trades WHERE result IS NOT NULL')
    total_pnl = c.fetchone()[0] or 0
    
    c.execute('SELECT COUNT(*) FROM trades WHERE result > 0')
    winning_trades = c.fetchone()[0]
    
    winrate = (winning_trades / total_trades * 100) if total_trades > 0 else 0
    
    conn.close()
    
    return jsonify({
        "total_trades": total_trades,
        "total_pnl": round(total_pnl, 2),
        "winning_trades": winning_trades,
        "winrate": round(winrate, 2)
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)
