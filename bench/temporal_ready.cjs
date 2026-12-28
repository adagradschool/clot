// Makes Temporal's namespace `default`, and waits until workflows can start in it.
const { Connection, Client } = require(require.resolve('@temporalio/client', { paths: [process.argv[2]] }));
(async () => {
  for (let i = 0; ; i++) {
    try {
      const connection = await Connection.connect({ address: process.argv[3] ?? '127.0.0.1:7233', connectTimeout: 2000 });
      const day = { seconds: 86400, nanos: 0 };
      await connection.workflowService.registerNamespace({ namespace: 'default', workflowExecutionRetentionPeriod: day })
        .catch((e) => { if (e.code !== 6) throw e; });  // it's there already
      await new Client({ connection }).workflow.start('nothing', { taskQueue: 'nobody', workflowId: 'ready', workflowIdConflictPolicy: 'USE_EXISTING' })
        .then((h) => h.terminate());
      return connection.close();
    } catch (e) {
      if (i > 120) throw e;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
})().then(() => process.exit(0), (e) => { console.error(e); process.exit(1); });
