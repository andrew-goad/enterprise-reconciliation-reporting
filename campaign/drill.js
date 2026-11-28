/* Read the verified CDS campaign offline, including directly from file://. */
(() => {
  "use strict";
  const dataDirectory = new URL("drill-data/", document.currentScript.src);
  const pending = new Map();
  const indexCache = new Map();
  const shardCache = new Map();
  let metaPromise;

  const own = (object, key) => Object.prototype.hasOwnProperty.call(object, key);

  // Classic scripts allow on-demand reads of sibling files in an extracted
  // offline kit. A file registers a single verified payload, then leaves the DOM.
  window.CDSCampaignPayload = (key, value) => {
    const request = pending.get(key);
    if (request) request.value = value;
  };

  function loadPayload(key) {
    if (pending.has(key)) return pending.get(key).promise;
    const request = {};
    pending.set(key, request);
    request.promise = new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.async = true;
      script.src = new URL(key + ".js", dataDirectory).href;
      const finish = () => {
        script.remove();
        pending.delete(key);
      };
      script.onerror = () => {
        finish();
        reject(new Error("Could not read the campaign data. Extract the complete kit and reopen the explorer."));
      };
      script.onload = () => {
        finish();
        if (!own(request, "value")) reject(new Error("The campaign data file is incomplete."));
        else resolve(request.value);
      };
      document.head.append(script);
    });
    return request.promise;
  }

  async function metadata() {
    if (!metaPromise) {
      metaPromise = loadPayload("meta").catch(error => {
        metaPromise = null;
        throw error;
      });
    }
    return metaPromise;
  }

  async function decodeFile(key, record) {
    const encoded = await loadPayload(key);
    if (typeof encoded !== "string") throw new Error("Invalid data payload.");
    if (typeof DecompressionStream !== "function" || !globalThis.crypto?.subtle) {
      throw new Error("Open the extracted kit in a current version of Chrome, Edge, Firefox or Safari. A hosted copy requires HTTPS or localhost.");
    }
    const binary = Uint8Array.from(atob(encoded), c => c.charCodeAt(0));
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", binary));
    const sha = Array.from(digest, value => value.toString(16).padStart(2, "0")).join("");
    if (sha !== record.sha256) throw new Error("Campaign data checksum differs. Re-extract the verified kit.");
    const stream = new Blob([binary]).stream().pipeThrough(new DecompressionStream("gzip"));
    const bytes = new Uint8Array(await new Response(stream).arrayBuffer());
    if (bytes.length !== record.uncompressedBytes) throw new Error("Incomplete campaign data after decompression.");
    return bytes;
  }

  function cached(cache, key, maximum, loader) {
    if (cache.has(key)) {
      const value = cache.get(key);
      cache.delete(key);
      cache.set(key, value);
      return value;
    }
    const promise = loader().catch(error => {
      if (cache.get(key) === promise) cache.delete(key);
      throw error;
    });
    cache.set(key, promise);
    if (cache.size > maximum) cache.delete(cache.keys().next().value);
    return promise;
  }

  const isOffer = value => value === "APPROVE" || value === "COUNTEROFFER";

  function groupAt(meta, input) {
    const key = String(input).trim().toUpperCase();
    if (!own(meta.groups, key)) throw new Error("Unknown comparison group.");
    return key;
  }

  function officialId(number) {
    return "APP-" + String(number).padStart(8, "0");
  }

  function numberFromId(input, max) {
    const match = /^(?:APP-)?([0-9]{1,8})$/i.exec(String(input).trim());
    const n = match ? Number(match[1]) : 0;
    if (!Number.isInteger(n) || n < 1 || n > max) throw new Error("Enter an application ID from APP-00000001 through " + officialId(max) + ".");
    return n;
  }

  async function get(groupInput, application) {
    const meta = await metadata();
    const group = groupAt(meta, groupInput);
    const seq = numberFromId(application, meta.applications);
    const shardInfo = meta.shards[Math.floor((seq - 1) / meta.shardSize)];
    if (seq < shardInfo.first || seq > shardInfo.last) throw new Error("Application ID is absent from the campaign.");
    const shard = await cached(shardCache, shardInfo.first, 8, async () => {
      const data = await decodeFile("shard-" + shardInfo.first, shardInfo);
      const parsed = JSON.parse(new TextDecoder("utf-8", {fatal: true}).decode(data));
      if (parsed.first !== shardInfo.first || parsed.rows.length !== shardInfo.last - shardInfo.first + 1) {
        throw new Error("Application range does not match the campaign manifest.");
      }
      return parsed;
    });
    const [sources, sourceRefs, decisions, decisionRefs] = shard.rows[seq - shard.first];
    const [base, candidate] = meta.groups[group];
    const sourceRef = meta.runSource[base];
    if (sourceRef !== meta.runSource[candidate]) throw new Error("The two policies have different source runs.");
    const asObject = (names, vector) => Object.fromEntries(names.map((name, i) => [
      name, vector[i] !== null && meta.symbolFields.includes(name) ? shard.words[vector[i]] : vector[i]
    ]));
    const baseline = asObject(meta.outcomeFields, decisions[decisionRefs[base]]);
    const challenger = asObject(meta.outcomeFields, decisions[decisionRefs[candidate]]);
    return {
      applicationId: officialId(seq), group, sourceRun: meta.sources[sourceRef],
      baseRun: meta.runs[base], challengerRun: meta.runs[candidate],
      source: asObject(meta.sourceFields, sources[sourceRefs[sourceRef]]),
      baseline, challenger,
      changedFields: meta.outcomeFields.filter(field => baseline[field] !== challenger[field]),
      baselineProvenance: meta.executionProvenance[meta.runs[base]],
      challengerProvenance: meta.executionProvenance[meta.runs[candidate]]
    };
  }

  function criteria(meta, opts) {
    const filter = opts.filter ?? "all";
    const known = ["all", "any", "decision", "gained", "lost", "offer", "unchanged", "field", "transition"];
    if (!known.includes(filter)) throw new Error("Unknown change filter.");
    let bit;
    if (filter === "field") {
      let position = meta.outcomeFields.indexOf(opts.field);
      if (position < 0) position = meta.fieldNames.indexOf(opts.field);
      if (position < 0) throw new Error("Unknown policy output field.");
      bit = 1 << position;
    }
    if (filter === "transition" && (!meta.categories.includes(opts.from) || !meta.categories.includes(opts.to))) {
      throw new Error("Select a valid baseline and challenger decision.");
    }
    return (mask, before, after) => {
      switch (filter) {
        case "all": return true;
        case "any": return mask !== 0;
        case "unchanged": return mask === 0;
        case "decision": return before !== after;
        case "gained": return !isOffer(before) && isOffer(after);
        case "lost": return isOffer(before) && !isOffer(after);
        case "offer": return isOffer(before) !== isOffer(after);
        case "field": return (mask & bit) !== 0;
        case "transition": return before === opts.from && after === opts.to;
      }
    };
  }

  async function list(groupInput, opts = {}) {
    const meta = await metadata();
    const group = groupAt(meta, groupInput);
    const size = opts.pageSize ?? 12;
    const requestedPage = opts.page ?? 1;
    if (!Number.isInteger(size) || size < 1 || size > 500 ||
        !Number.isSafeInteger(requestedPage) || requestedPage < 1) {
      throw new Error("The page size must be from 1 to 500 and the page number must be positive.");
    }
    const matches = opts.filter === "borderline"
      ? window.CampaignBorderline.matcher(group, opts.border || {})
      : criteria(meta, opts);
    const index = await cached(indexCache, group, 5, () => decodeFile("index-" + group, meta.indexes[group]));
    const hits = [];
    for (let i = 0; i < index.length; i += 3) {
      const mask = index[i] | (index[i + 1] << 8);
      const pair = index[i + 2];
      const before = meta.categories[pair >> 2];
      const after = meta.categories[pair & 3];
      if (matches(mask, before, after, i / 3 + 1)) hits.push(i);
    }
    const pages = Math.ceil(hits.length / size);
    const page = Math.min(requestedPage, Math.max(1, pages));
    const rows = hits.slice((page-1)*size, page*size).map(i => {
      const mask = index[i] | (index[i+1] << 8);
      const pair = index[i+2];
      return {
        applicationId: officialId(i/3 + 1), before: meta.categories[pair >> 2], after: meta.categories[pair & 3],
        changedFields: meta.outcomeFields.filter((field, bit) => (mask & (1 << bit)) !== 0)
      };
    });
    return {total: hits.length, page, pageSize: size, pages, rows};
  }

  window.CampaignDrill = Object.freeze({get, list});
})();
