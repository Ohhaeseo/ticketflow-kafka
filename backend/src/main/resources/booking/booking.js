const userInput = document.querySelector('#user');
const requestedUser = Number(new URLSearchParams(location.search).get('user'));
const user = Number.isInteger(requestedUser) && requestedUser >= 1 && requestedUser <= 1000 ? requestedUser : 1;
const eventsPanel = document.querySelector('#events');
const reservationsPanel = document.querySelector('#reservations');
const eventTemplate = document.querySelector('#event-template');
const reservationTemplate = document.querySelector('#reservation-template');
const eventForm = document.querySelector('#event-form');
const addEventButton = eventForm.querySelector('button');
const refreshButton = document.querySelector('#refresh');
const notice = document.querySelector('#notice');

const number = new Intl.NumberFormat('ko-KR');
const date = new Intl.DateTimeFormat('ko-KR', { dateStyle: 'medium', timeStyle: 'short' });
const statusLabels = { QUEUED: '처리 중', CONFIRMED: '예약 확정', SOLD_OUT: '매진', FAILED: '처리 실패' };
const pollInterval = 1500;
const pollWindow = 45_000;
let events = [];
let reservations = [];
let eventsError = '';
let reservationsError = '';
let busy = false;
let pollTimer;
let pollUntil = 0;

userInput.value = user;
document.querySelector('#current-user').textContent = `사용자 ${user}`;

async function api(path, { method = 'GET', body, key } = {}) {
  const headers = { Accept: 'application/json', 'X-Test-User-Id': String(user) };
  if (body) headers['Content-Type'] = 'application/json';
  if (key) headers['Idempotency-Key'] = key;

  const response = await fetch(`/api/v1${path}`, {
    method, headers, body: body && JSON.stringify(body), cache: 'no-store', signal: AbortSignal.timeout(8000),
  });
  const data = await response.json().catch(() => null);
  if (!response.ok) {
    const error = new Error(data?.message || `요청에 실패했습니다 (HTTP ${response.status}).`);
    error.details = data;
    throw error;
  }
  if (!data) throw new Error('서버 응답을 읽을 수 없습니다.');
  return data;
}

function errorText(error) {
  if (error.name === 'TimeoutError') return '서버 응답 시간이 초과됐습니다. 잠시 후 다시 시도하세요.';
  if (error instanceof TypeError) return '서버에 연결할 수 없습니다. 앱 실행 상태를 확인하세요.';
  return error.message;
}

function showNotice(message = '', isError = false) {
  notice.textContent = message;
  notice.hidden = !message;
  notice.toggleAttribute('data-error', isError);
}

function placeholder(message) {
  const element = document.createElement('p');
  element.className = 'placeholder';
  element.textContent = message;
  return element;
}

function saleStatus(event, now) {
  if (now < Date.parse(event.salesStartAt)) return ['예매 예정', false];
  if (now >= Date.parse(event.salesEndAt)) return ['예매 종료', false];
  if (event.remainingTickets < 1) return ['매진', false];
  return ['예매 중', true];
}

function replaceIfChanged(panel, nodes) {
  const fragment = document.createDocumentFragment();
  fragment.append(...nodes);
  const same = panel.childNodes.length === fragment.childNodes.length
    && Array.from(fragment.childNodes).every((node, index) => node.isEqualNode(panel.childNodes[index]));
  if (!same) panel.replaceChildren(fragment);
}

function render() {
  const reservedEvents = new Set(reservations.map(({ eventId }) => eventId));
  const eventNames = new Map(events.map(({ id, title }) => [id, title]));
  const now = Date.now();

  const eventCards = events.map(event => {
    const card = eventTemplate.content.firstElementChild.cloneNode(true);
    const [status, onSale] = saleStatus(event, now);
    card.querySelector('.sale-state').textContent = status;
    card.querySelector('h3').textContent = event.title;
    card.querySelector('.sale-period').textContent = `예매 기간 ${date.format(new Date(event.salesStartAt))} ~ ${date.format(new Date(event.salesEndAt))}`;
    card.querySelector('.stock').textContent = `남은 좌석 ${number.format(event.remainingTickets)} / ${number.format(event.totalTickets)}`;
    const button = card.querySelector('button');
    const hasReservation = reservedEvents.has(event.id);
    button.dataset.event = event.id;
    button.disabled = hasReservation || !onSale;
    button.textContent = hasReservation ? '예약 내역 있음' : onSale ? '예약하기' : status;
    return card;
  });
  if (eventsError) eventCards.unshift(placeholder(eventsError));
  if (!eventCards.length) eventCards.push(placeholder('등록된 공연이 없습니다. 테스트 공연을 추가해 보세요.'));
  replaceIfChanged(eventsPanel, eventCards);

  const reservationCards = reservations.map(reservation => {
    const card = reservationTemplate.content.firstElementChild.cloneNode(true);
    card.querySelector('h3').textContent = eventNames.get(reservation.eventId) ?? `공연 #${reservation.eventId}`;
    const badge = card.querySelector('.reservation-state');
    badge.dataset.state = reservation.status;
    badge.textContent = statusLabels[reservation.status] ?? reservation.status;
    card.querySelector('.reservation-meta').textContent = `예약 #${reservation.reservationId} · ${date.format(new Date(reservation.createdAt))}`;
    if (reservation.failureReason && reservation.status === 'FAILED') {
      const failure = card.querySelector('.failure');
      failure.textContent = reservation.failureReason;
      failure.hidden = false;
    }
    return card;
  });
  if (reservationsError) reservationCards.unshift(placeholder(reservationsError));
  if (!reservationCards.length) reservationCards.push(placeholder('아직 접수한 예약이 없습니다.'));
  if (now >= pollUntil && reservations.some(({ status }) => status === 'QUEUED')) {
    reservationCards.push(placeholder('처리가 진행 중입니다. 새로고침으로 상태를 다시 확인할 수 있습니다.'));
  }
  replaceIfChanged(reservationsPanel, reservationCards);
}

async function load() {
  const [eventResult, reservationResult] = await Promise.allSettled([api('/events'), api('/users/me/reservations')]);
  eventsError = eventResult.status === 'fulfilled' ? '' : `공연 목록을 가져오지 못했습니다. ${errorText(eventResult.reason)}`;
  reservationsError = reservationResult.status === 'fulfilled' ? '' : `예약 목록을 가져오지 못했습니다. ${errorText(reservationResult.reason)}`;
  if (eventResult.status === 'fulfilled') events = eventResult.value;
  if (reservationResult.status === 'fulfilled') reservations = reservationResult.value;
  render();
}

async function run(action) {
  if (busy) return;
  clearTimeout(pollTimer);
  busy = true;
  refreshButton.disabled = true;
  addEventButton.disabled = true;
  eventsPanel.setAttribute('aria-busy', 'true');
  try {
    await action();
  } catch (error) {
    showNotice(errorText(error), true);
  } finally {
    busy = false;
    refreshButton.disabled = false;
    addEventButton.disabled = false;
    eventsPanel.removeAttribute('aria-busy');
    if (Date.now() < pollUntil && reservations.some(({ status }) => status === 'QUEUED')) {
      pollTimer = setTimeout(() => run(load), pollInterval);
    }
  }
}

function refresh() {
  return run(async () => {
    showNotice();
    pollUntil = Date.now() + pollWindow;
    await load();
  });
}

async function reserve(eventId) {
  showNotice();
  let reservation;
  try {
    reservation = await api('/reservations', {
      method: 'POST', body: { eventId }, key: `ticketflow-web-${user}-${eventId}`,
    });
  } catch (error) {
    if (error.details?.code !== 'RESERVATION_ALREADY_EXISTS') throw error;
    showNotice('이미 접수된 예약입니다. 내 예약에서 확인하세요.');
    await load();
    return;
  }

  pollUntil = Date.now() + pollWindow;
  reservations = [reservation, ...reservations.filter(item => item.reservationId !== reservation.reservationId)];
  render();
  await load();
}

eventsPanel.addEventListener('click', event => {
  const button = event.target.closest('button[data-event]');
  if (!button || busy) return;
  button.disabled = true;
  run(async () => {
    try {
      await reserve(Number(button.dataset.event));
    } finally {
      button.disabled = false;
    }
  });
});

eventForm.addEventListener('submit', event => {
  event.preventDefault();
  const fields = new FormData(eventForm);
  const title = String(fields.get('title')).trim();
  if (!title) {
    showNotice('공연 이름을 입력하세요.', true);
    return;
  }

  run(async () => {
    showNotice();
    const now = Date.now();
    await api('/events', {
      method: 'POST',
      body: {
        title,
        totalTickets: Number(fields.get('totalTickets')),
        salesStartAt: new Date(now).toISOString(),
        salesEndAt: new Date(now + 24 * 60 * 60 * 1000).toISOString(),
      },
    });
    document.querySelector('#setup').open = false;
    showNotice('테스트 공연을 추가했습니다.');
    await load();
  });
});

refreshButton.addEventListener('click', refresh);
refresh();
