# SmartMoney V5.7 Live Bridge (초기 연동판)

BYBIT BTCUSDT linear perpetual, 3분봉 전용. 공개 WebSocket 체결, 최우선 호가, 확정봉 수집 및 TradingView V4.26 B 알림 표시. 자동 주문, 확률 예측, 모델 재학습, Telegram은 아직 없음. TradingView 데이터는 표시 전용이며 학습에 사용하지 않음. 거래소 API 키 불필요.

## Railway 배포 (아이폰 Safari)
1. GitHub에서 비공개 저장소를 생성하고 ZIP을 파일 앱에서 풀어 app.py, requirements.txt, Dockerfile을 저장소 루트에 업로드. ZIP 자체를 저장소에 넣는 것이 아님.
2. Railway에서 New Project → Deploy from GitHub repo. GitHub 권한 허용 및 저장소 선택.
3. 서비스 Variables에 DASH_PASSWORD (16자 이상 무작위 비밀번호), WEBHOOK_TOKEN (24자 이상 무작위 영문/숫자/하이픈/밑줄), DATA_DIR=/data 설정. 실제 값은 사용자가 직접 생성, 공유 금지.
4. 서비스에 Volume을 붙이고 mount path /data 지정. 공개 HTTP 도메인을 생성하고 HTTPS 주소에 접속. 로그인 사용자 admin, 비밀번호 DASH_PASSWORD. 단일 replica로 운영. Serverless/sleep 비활성화. 필요 시 healthcheck path /health 지정 (서버 생존 여부만 확인).
5. B 지표 새 신호 알림 허용 켜기. TradingView의 기존 알림을 새로 생성: V4.26.2 B → 모든 alert() 함수 호출. Webhook URL에 https://<Railway 도메인>/hook/<WEBHOOK_TOKEN> 입력. TradingView 2단계 인증 필요. 기존 메시지는 변경하지 않음. named alertcondition 메시지는 이 초기 서버에서 지원하지 않음. 웹훅 URL 자체가 비밀이므로 공유 금지.
6. TradingView 알림 조건이 실제 충족되어야 수신됨. 대시보드 수신 목록은 재시작 시 초기화. 거래소 확정봉 집계는 Volume에 유지.

## 데이터 및 한계
- 체결 ID 중복 제거(최근 100,000개), 재연결, 3분봉 종료 후 15초 도착 유예, 거래량 일치(0.1% 허용), 최소 호가 샘플 120초, 부분 세션 제외. 검사를 통과해도 완전성이 보장되지는 않음.
- 주문장은 최우선 매수/매도 호가만, 원본 틱 미저장, 연결 끊김 중 데이터 백필 미지원. 중단된 미확정 집계는 폐기. 수집 공백은 복구되지 않음.
- SQLite에 확정봉과 수급 요약을 저장. 지속적인 저장 공간 및 사용량 확인 필요.
- 화면 2초 갱신, 서버는 공개 WebSocket 이벤트 처리. 실제 연결과 Railway 배포는 미검증.
- 로컬 검증: python test_app.py (aiohttp 설치 필요). 테스트는 모의 메시지로 실행, 실제 네트워크 시험 아님.
