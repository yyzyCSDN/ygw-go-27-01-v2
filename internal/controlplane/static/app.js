(function () {
  async function json(path, options) {
    const response = await fetch(path, options);
    if (!response.ok) throw new Error(await response.text());
    return response.json();
  }
  function rows(values) {
    if (!values || !values.length) return '<p>暂无数据</p>';
    const keys = Object.keys(values[0]);
    const head = '<tr>' + keys.map(k => '<th>' + k + '</th>').join('') + '</tr>';
    const body = values.map(v => '<tr>' + keys.map(k => '<td>' + JSON.stringify(v[k]) + '</td>').join('') + '</tr>').join('');
    return '<table>' + head + body + '</table>';
  }
  async function loadHealth() {
    const node = document.getElementById('health');
    if (!node) return;
    const health = await json('/api/health');
    node.innerHTML = '<p>状态：<span class="' + (health.status === 'ready' ? 'ok' : 'bad') + '">' + health.status + '</span></p>';
  }
  async function loadTopics() {
    const node = document.getElementById('topics');
    if (!node) return;
    node.innerHTML = rows(await json('/api/topics'));
  }
  async function loadTopicTable() {
    const table = document.getElementById('topic-table');
    if (!table) return;
    table.outerHTML = rows(await json('/api/topics'));
  }
  async function loadConsumers() {
    const table = document.getElementById('consumer-table');
    if (!table) return;
    table.outerHTML = rows(await json('/api/groups'));
  }
  async function loadBrokers() {
    const table = document.getElementById('broker-table');
    if (!table) return;
    table.outerHTML = rows(await json('/api/peers'));
  }
  async function bindForms() {
    const create = document.getElementById('create-topic');
    if (create) create.addEventListener('submit', async function (event) {
      event.preventDefault();
      const data = new FormData(create);
      await json('/api/topics', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: data.get('name'), partitions: Number(data.get('partitions')), replication: Number(data.get('replication')), tenant: 'demo', max_message_bytes: 1048576, retention: { keep_bytes: 10485760, keep_duration_ns: 3600000000000 } }) });
      loadTopicTable();
    });
    const register = document.getElementById('register-consumer');
    if (register) register.addEventListener('submit', async function (event) {
      event.preventDefault();
      const data = new FormData(register);
      await json('/api/groups', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ group: data.get('group'), topic: data.get('topic'), member: data.get('member') }) });
      loadConsumers();
    });
  }
  window.addEventListener('DOMContentLoaded', function () {
    loadHealth();
    loadTopics();
    loadTopicTable();
    loadConsumers();
    loadBrokers();
    bindForms();
  });
})();
