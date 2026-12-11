'use strict';

/**
 * Module dependencies.
 */

const Client = require('mongodb').MongoClient;
const zlib = require('zlib');
const _ = require('lodash');

// The MongoClient options the store passes on. The driver (4+) throws a MongoParseError
// for a name it does not know, so only names that driver 7 accepts are listed here.
const validOptionNames = ['appName', 'auth', 'authMechanism', 'authMechanismProperties', 'authSource',
  'checkServerIdentity', 'compressors', 'connectTimeoutMS', 'directConnection', 'family',
  'forceServerObjectId', 'heartbeatFrequencyMS', 'ignoreUndefined', 'j', 'journal',
  'keepAliveInitialDelay', 'maxIdleTimeMS', 'maxPoolSize', 'maxStalenessSeconds', 'minPoolSize',
  'noDelay', 'pkFactory', 'promoteBuffers', 'promoteLongs', 'promoteValues', 'raw', 'readConcern',
  'readPreference', 'replicaSet', 'retryReads', 'retryWrites', 'serializeFunctions',
  'serverSelectionTimeoutMS', 'socketTimeoutMS', 'ssl', 'tls', 'tlsAllowInvalidCertificates',
  'tlsAllowInvalidHostnames', 'tlsCAFile', 'tlsCertificateKeyFile', 'tlsCertificateKeyFilePassword',
  'tlsInsecure', 'w', 'waitQueueTimeoutMS', 'wtimeout', 'wtimeoutMS'
];

// Names from driver 3 that driver 7 renamed.
const renamedOptions = { poolSize: 'maxPoolSize', appname: 'appName' };

// Any other driver 3 name (autoReconnect, reconnectTries, useNewUrlParser, useUnifiedTopology,
// promiseLibrary, bufferMaxEntries, keepAlive, ...) is not in the list above and is dropped:
// the driver reconnects on its own and has a single topology, so there is nothing to carry over.

// TLS settings from driver 3 that have a different shape now. Dropping them silently would change
// who the store trusts or how it authenticates, so they stop the store with a pointer to the new name.
const replacedTlsOptions = {
  sslValidate: 'tlsAllowInvalidCertificates (the opposite value)',
  sslCA: 'tlsCAFile (a path, not the certificate)',
  sslCert: 'tlsCertificateKeyFile (a path)',
  sslKey: 'tlsCertificateKeyFile (a path)',
  sslPass: 'tlsCertificateKeyFilePassword',
  sslCRL: 'tlsCRLFile'
};

/**
 * The MongoClient options for the options the store was created with.
 *
 * @param {Object} options
 * @return {Object}
 * @api private
 */
function clientOptions(options) {
  Object.keys(replacedTlsOptions).forEach((name) => {
    if (options[name] !== undefined)
      throw new Error('cache-manager-mongodb: the option "' + name + '" is not supported by mongodb 7, use ' + replacedTlsOptions[name]);
  });
  const mapped = {};
  Object.keys(renamedOptions).forEach((name) => {
    if (options[name] !== undefined && options[renamedOptions[name]] === undefined)
      mapped[renamedOptions[name]] = options[name];
  });
  return Object.assign(mapped, _.pick(options, validOptionNames));
}


/**
 * MongoStore constructor.
 *
 * @param {Object} options
 * @api public
 */

class MongoStore {

  constructor(args) {
    var store = this;
    store.uri = (args.uri) ? args.uri : 'mongodb://localhost:27017/cache';
    store.options = (args.options) ? args.options : {};
    store.MongoOptions = store.options;
    store.MongoOptions.ttl = (store.MongoOptions.ttl) ? store.MongoOptions.ttl : 60 * 1000;
    store.name = 'mongodb';
    store.expireKey = 'expire';
    store.db = store.MongoOptions.db;
    store.coll = store.MongoOptions.collection || 'cacheman';
    store.compression = store.MongoOptions.compression || false;
    return this;
  }

  getCollection() {
    var store = this;

    return new Promise((resolve, reject) => {
      try {
        if (store.client && store.collection)
          return resolve(store.collection);
        return resolve(store.initClient());
      } catch(error) {
        reject(error);
      }
    });

  }

  initClient() {
    var store = this;
    let uri = store.uri;

    return Client.connect(uri, clientOptions(store.MongoOptions)
    ).then((client) => {
      return client.db(store.db);
    }).then((db) => {
      store.client = db;
      return store.initColl();
    }).then(() => {
      return store.collection;
    }).catch((err) => {
      console.log(err);
      throw err;
    });
  }

  /**
   * Init Collection on db
   */
  initColl() {
    var self = this;
    return self.checkColl()
      .then((collection) => {
        if (collection) {
          self.collection = collection;
          return collection;
        }
        //if not exist create it with index
        return self.client.createCollection(self.coll).catch((err) => {
          // another process created it between the check and now (NamespaceExists)
          if (err && err.code === 48)
            return self.client.collection(self.coll);
          throw err;
        }).then((coll) => {
          self.collection = coll;
          //create Expire index that hook TTL when date in expire is lower than expire field
          return self.collection.createIndex('expire', {
            expireAfterSeconds: 0
          });
        }).then(() => {
          return self.collection.createIndex('key', {
            unique: true
          });
        })
      })
  }

  /**
   * Resolve the collection if it exists, otherwise nothing.
   * (driver 3 did this with collection(name, { strict: true }, callback), which is gone.)
   */
  checkColl() {
    var self = this;
    return self.client.listCollections({ name: self.coll }, { nameOnly: true }).toArray()
      .then((found) => found.length ? self.client.collection(self.coll) : undefined);
  }

  /**
   * Compress data value.
   *
   * @param {Object} data
   * @api public
   */
  compress(data) {
    return new Promise((resolve, reject) => {
      // Data is not of a "compressable" type (currently only Buffer)
      if (!Buffer.isBuffer(data)) {
        return reject(new Error('Data is not of a "compressable" type (currently only Buffer)'));
      }
      zlib.gzip(data, (err, val) => {
        if (err)
          return reject(err);
        return resolve(val);
      });
    });
  }

  /**
   * Decompress data value.
   *
   * @param {Object} value
   * @api public
   */
  decompress(value) {
    return new Promise((resolve, reject) => {
      value = (value.buffer && Buffer.isBuffer(value.buffer)) ? value.buffer : value;
      zlib.gunzip(value, (err, data) => {
        if (err)
          return reject(err);
        return resolve(data);
      });
    });
  }


  /**
   * Get an entry.
   *
   * @param {String} key
   * @param {} options
   * @param {fn} cb
   * @api public
   */

  get(key, options, cb) {
    var store = this;

    if (typeof options === 'function') {
      cb = options;
      options = {};
    }

    if (cb === undefined) {
      return new Promise(function (resolve, reject) {
        store.get(key, options, function (err, result) {
          err ? reject(err) : resolve(result)
        })
      })
    }

    store.getCollection()
      .then((collection) => {
        return collection.findOne({
          key: key
        });
      }).then((data) => {
        if (!data)
          return cb();
        if (data.expire < (new Date())) return cb();
        if (data.compressed)
          return cb(null, store.decompress(data.value));
        return cb(null, data.value);
      }).catch(err => cb(err));
  }

  /**
   * Set an entry.
   *
   * @param {String} key
   * @param {Mixed} val
   * @param {Object} options
   * @param {fn} cb
   * @api public
   */

  set(key, val, options, cb) {
    const store = this;

    if (typeof options === 'function') {
      cb = options;
      options = {};
    }

    if (cb === undefined) {
      return new Promise(function (resolve, reject) {
        store.set(key, val, options, function (err, result) {
          err ? reject(err) : resolve(result)
        })
      })
    }

    var data = {
      key: key,
      value: val
    };
    data.expire = new Date();

    //if new ttl generate expire Date else use standard TTL
    if (options && options.ttl)
      data.expire.setTime(data.expire.getTime() + (options.ttl * 1000));
    else
      data.expire.setTime(data.expire.getTime() + (store.MongoOptions.ttl * 1000));

    const query = {
      key: key
    };
    const opt = {
      upsert: true,
      w: 1
    };
    store.getCollection()
      .then((collection) => {
        if (store.compression) {
          return store.compress(data.value)
            .then((value) => {
              data.value = value;
              return collection.findOneAndUpdate(query, {
                '$set': data
              }, opt);
            });
        }
        return collection.findOneAndUpdate(query, {
          '$set': data
        }, opt);
      }).then((data) => {
        return cb(null, data);
      }).catch(err => cb(err));
  }

  /**
   * Delete an entry.
   *
   * @param {String} key
   * @param {Object} options
   * @param {fn} cb
   * @api public
   */

  del(key, options, cb) {
    var store = this;

    if (typeof options === 'function') {
      cb = options;
      options = {};
    }

    if (cb === undefined) {
      return new Promise(function (resolve, reject) {
        store.del(key, options, function (err, result) {
          err ? reject(err) : resolve(result)
        })
      })
    }

    store.getCollection()
      .then((collection) => {
        return collection.deleteOne({
          key: key
        });
      }).then((r) => {
        if (r.deletedCount)
          return cb(null, true);
        return cb(null, false);
      }).catch(err => cb(err));
  }

  /**
   * Clear all entries for this bucket.
   *
   * @param {String} key
   * @param {fn} cb
   * @api public
   */

  reset(key, cb) {
    var store = this;

    if (typeof key === 'function') {
      cb = key;
      key = {};
    }

    if (cb === undefined) {
      return new Promise(function (resolve, reject) {
        store.reset(key, function (err, result) {
          err ? reject(err) : resolve(result)
        })
      })
    }
    store.getCollection()
      .then((collection) => {
        return collection.deleteMany({}, {
          w: 1
        });
      }).then(() => {
        return cb(null, true);
      })
      .catch(err => cb(err));
  }

  isCacheableValue(value) {
    return value !== null && value !== undefined;
  }
}

/**
 * Export `MongoStore`.
 */

exports = module.exports = {
  create: (args) => {
    return new MongoStore(args);
  },
  clientOptions
};
