'use strict';

// Runs against a real MongoDB: MONGO_URL=mongodb://127.0.0.1:27017/ncmm_test npm test
const assert = require('assert');
const { MongoClient } = require('mongodb');
const store = require('../index.js');

const mongoUri = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017/ncmm_test';
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

describe('node-cache-manager-mongodb', function () {
  this.timeout(15000);

  let mongoClient;
  let db;
  const stores = [];
  const collections = [];

  // a store on a fresh collection name, so a run never depends on what an earlier run left behind
  function create(name, options) {
    const coll = name + '_' + Date.now() + '_' + Math.floor(Math.random() * 1e6);
    collections.push(coll);
    const s = store.create({ uri: mongoUri, options: Object.assign({ collection: coll, ttl: 60 }, options) });
    stores.push(s);
    return s;
  }

  before('connect to mongo', async function () {
    mongoClient = await MongoClient.connect(mongoUri);
    db = mongoClient.db();
  });

  after('clean up', async function () {
    for (const s of stores) {
      if (s.client) await s.client.client.close();
    }
    for (const coll of collections) await db.dropCollection(coll).catch(() => {});
    await mongoClient.close();
  });

  describe('first use', function () {
    it('creates the collection with the expiry and the unique key index', async function () {
      const s = create('first');
      await s.set('k', 'v');
      const indexes = await db.collection(s.coll).indexes();
      const expire = indexes.find((i) => i.key.expire === 1);
      const key = indexes.find((i) => i.key.key === 1);
      assert.ok(expire, 'index on expire');
      assert.strictEqual(expire.expireAfterSeconds, 0);
      assert.ok(key, 'index on key');
      assert.strictEqual(key.unique, true);
    });

    it('uses a collection that already exists, without recreating it', async function () {
      const first = create('existing');
      await first.set('a', 1);
      const second = store.create({ uri: mongoUri, options: { collection: first.coll, ttl: 60 } });
      stores.push(second);
      assert.strictEqual(await second.get('a'), 1);
    });

    it('survives two stores creating the same collection at the same time', async function () {
      const a = create('race');
      const b = store.create({ uri: mongoUri, options: { collection: a.coll, ttl: 60 } });
      stores.push(b);
      await Promise.all([a.set('x', 1), b.set('y', 2)]);
      assert.strictEqual(await a.get('y'), 2);
      assert.strictEqual(await b.get('x'), 1);
    });
  });

  describe('entries', function () {
    it('sets and gets a value, and gets nothing for an unknown key', async function () {
      const s = create('entries');
      await s.set('user', { name: 'a', n: 1 });
      assert.deepStrictEqual(await s.get('user'), { name: 'a', n: 1 });
      assert.strictEqual(await s.get('nope'), undefined);
    });

    it('overwrites a value for the same key', async function () {
      const s = create('overwrite');
      await s.set('k', 'one');
      await s.set('k', 'two');
      assert.strictEqual(await s.get('k'), 'two');
      assert.strictEqual(await db.collection(s.coll).countDocuments({ key: 'k' }), 1);
    });

    it('does not return an entry past its ttl, without waiting for the TTL monitor', async function () {
      const s = create('expiry');
      await s.set('short', 'v', { ttl: 0.2 });
      await s.set('long', 'v', { ttl: 60 });
      await wait(500);
      assert.strictEqual(await s.get('short'), undefined);
      assert.strictEqual(await s.get('long'), 'v');
    });

    it('del says whether it removed something', async function () {
      const s = create('del');
      await s.set('k', 'v');
      assert.strictEqual(await s.del('k'), true);
      assert.strictEqual(await s.get('k'), undefined);
      assert.strictEqual(await s.del('k'), false);
    });

    it('reset removes every entry', async function () {
      const s = create('reset');
      await Promise.all([s.set('a', 1), s.set('b', 2), s.set('c', 3)]);
      await s.reset();
      assert.strictEqual(await db.collection(s.coll).countDocuments({}), 0);
    });

    it('also works with callbacks', function (done) {
      const s = create('callbacks');
      s.set('k', 'v', function (err) {
        assert.ifError(err);
        s.get('k', function (err2, value) {
          assert.ifError(err2);
          assert.strictEqual(value, 'v');
          done();
        });
      });
    });
  });

  describe('client options', function () {
    it('maps the driver 3 names that were renamed', function () {
      assert.deepStrictEqual(store.clientOptions({ poolSize: 3, appname: 'svc' }), { maxPoolSize: 3, appName: 'svc' });
    });

    it('prefers the new name when both are given', function () {
      assert.deepStrictEqual(store.clientOptions({ poolSize: 3, maxPoolSize: 7 }), { maxPoolSize: 7 });
    });

    it('drops the options driver 7 removed, and the store\'s own', function () {
      const options = store.clientOptions({
        autoReconnect: true, useNewUrlParser: true, useUnifiedTopology: true, promiseLibrary: Promise,
        ttl: 60, collection: 'c', compression: false, db: 'd', maxPoolSize: 2
      });
      assert.deepStrictEqual(options, { maxPoolSize: 2 });
    });

    it('refuses the driver 3 TLS options instead of dropping them', function () {
      ['sslValidate', 'sslCA', 'sslCert', 'sslKey', 'sslPass', 'sslCRL'].forEach((name) => {
        assert.throws(() => store.clientOptions({ [name]: 'x' }), new RegExp(name));
      });
    });

    it('produces options the driver accepts', function () {
      const options = store.clientOptions({
        poolSize: 3, autoReconnect: true, tls: false, w: 1, readPreference: 'primary', retryWrites: true
      });
      new MongoClient(mongoUri, options).close();
    });

    it('works with the options gateway-messaging passes', async function () {
      const s = create('gateway', { ttl: 360 * 86400, compression: false, poolSize: 3, autoReconnect: true });
      await s.set('token', 'abc', { ttl: 30 });
      assert.strictEqual(await s.get('token'), 'abc');
    });

    it('fails on a refused TLS option when it is first used', async function () {
      const s = create('badtls', { sslCA: 'ca.pem' });
      await assert.rejects(s.get('k'), /sslCA/);
    });
  });
});
