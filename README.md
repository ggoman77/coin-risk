# 코인 시장 위험도

코인 시장 전체가 얼마나 과열됐는지 0~100점으로 보여주는 휴대폰용 웹페이지입니다.

- 0~30 저위험, 30~60 보통, 60~80 주의, 80~100 과열
- 낮은 점수는 "과열이 아니다"라는 뜻이며, 안전하거나 바닥이라는 뜻이 아닙니다.
- 공개 데이터만 사용합니다. 거래소 API 키와 매매 기능이 없습니다.
- 값을 못 가져온 지표는 "확인 안 됨"으로 표시하고 점수에서 뺍니다.
- 투자 권유가 아닙니다.

## 구성

| 파일 | 역할 |
|---|---|
| `index.html` | 화면 |
| `collect.py` | 지표 수집과 점수 계산 (비중과 기준점은 맨 위 `WEIGHT`, `CURVE`) |
| `etf.json` | 비트코인 현물 ETF 하루 순유입(백만 달러). 자동 수집 안 됨, 확인된 값만 직접 추가 |
| `data.json` | 최신 값과 기록 (자동으로 갱신) |
| `.github/workflows/update.yml` | 하루 여섯 번 수집하고 페이지에 반영 |

## 데이터 출처

Coin Metrics, Binance 공개 자료, OKX, alternative.me, DefiLlama, CoinGecko, Upbit, Bithumb, Farside Investors
