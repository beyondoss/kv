/**
 * Certificate settings are applied or refused, never dropped. Needs no
 * beyond-kv binary of its own: the servers here are plain Node ones.
 */
import "reflect-metadata";

import { createServer as createHttpServer } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import type { AddressInfo, Server } from "node:net";
import type { TLSSocket } from "node:tls";
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { generateTestCerts } from "./certs.js";

let certs: Awaited<ReturnType<typeof generateTestCerts>>;
let otherCa: string;
let secure: Server;
let plain: Server;
let httpsUrl: string;
let httpUrl: string;
/** One entry per request that reached a server: did it carry our client cert? */
let seen: boolean[] = [];

function listen(server: Server): Promise<number> {
  return new Promise((res) => {
    server.listen(0, "127.0.0.1", () => {
      res((server.address() as AddressInfo).port);
    });
  });
}

const BODY = "{}";

beforeAll(async () => {
  certs = await generateTestCerts();
  otherCa = (await generateTestCerts()).caPem;
  secure = createHttpsServer(
    {
      cert: certs.serverCertPem,
      key: certs.serverKeyPem,
      ca: certs.caPem,
      // Ask for a client cert without requiring one, so a request that left
      // without it is visible.
      requestCert: true,
      rejectUnauthorized: false,
    },
    (req, res) => {
      seen.push((req.socket as TLSSocket).authorized);
      res.setHeader("content-type", "application/json");
      res.end(BODY);
    },
  );
  plain = createHttpServer((_req, res) => {
    seen.push(false);
    res.setHeader("content-type", "application/json");
    res.end(BODY);
  });
  httpsUrl = `https://127.0.0.1:${await listen(secure)}`;
  httpUrl = `http://127.0.0.1:${await listen(plain)}`;
});

afterAll(() => {
  secure.close();
  plain.close();
});

afterEach(() => {
  seen = [];
  vi.doUnmock("undici");
  vi.resetModules();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function allSettings() {
  return {
    ca: certs.caPem,
    cert: certs.clientCertPem,
    key: certs.clientKeyPem,
  };
}

/** One GET through a fresh client; the result's error is thrown. */
async function call(opts: Record<string, unknown>): Promise<void> {
  const { createHttpKvClient } = await import("../http.js");
  const kv = createHttpKvClient({ url: "", retries: 0, ...opts });
  const { error } = await kv.get("k");
  await kv.close();
  if (error) {
    throw new Error(`${error.message} ${String((error as Error).cause)}`);
  }
}

describe("tls settings", () => {
  it("uses the CA and client certificate", async () => {
    await call({ url: httpsUrl, tls: allSettings() });
    expect(seen).toEqual([true]);
  });

  it("refuses a server the CA did not sign", async () => {
    await expect(
      call({ url: httpsUrl, tls: { ...allSettings(), ca: otherCa } }),
    ).rejects.toThrow();
    expect(seen).toEqual([]);
  });

  it("refuses tls together with a custom fetch", async () => {
    await expect(
      call({ url: httpsUrl, tls: allSettings(), fetch: globalThis.fetch }),
    ).rejects.toThrow(/tls\.ca, tls\.cert, tls\.key could not be used.*fetch/);
    expect(seen).toEqual([]);
  });

  it("refuses tls on a URL that is not https", async () => {
    await expect(call({ url: httpUrl, tls: allSettings() })).rejects.toThrow(
      /could not be used.*https/,
    );
    expect(seen).toEqual([]);
  });

  it("hands Deno the client certificate under both its names", async () => {
    const createHttpClient = vi.fn(() => ({}));
    vi.stubGlobal("Deno", { createHttpClient });
    vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(BODY));
    await call({ url: httpsUrl, tls: allSettings() });
    expect(createHttpClient).toHaveBeenCalledWith(
      expect.objectContaining({
        cert: certs.clientCertPem,
        key: certs.clientKeyPem,
        certChain: certs.clientCertPem,
        privateKey: certs.clientKeyPem,
      }),
    );
  });

  it("makes watch throw too, not retry in silence", async () => {
    vi.doMock("undici", () => {
      throw new Error("Cannot find package 'undici'");
    });
    vi.resetModules();
    const { createHttpKvClient } = await import("../http.js");
    const kv = createHttpKvClient({ url: httpsUrl, tls: allSettings() });
    await expect(kv.watch("k").next()).rejects.toThrow(/could not be used/);
    expect(seen).toEqual([]);
  });

  describe("when the TLS library cannot be loaded", () => {
    function breakLibrary() {
      vi.doMock("undici", () => {
        throw new Error("Cannot find package 'undici'");
      });
      vi.resetModules();
    }

    it("throws, naming the settings, and sends nothing", async () => {
      breakLibrary();
      const fetch = vi.spyOn(globalThis, "fetch");
      await expect(call({ url: httpsUrl, tls: allSettings() })).rejects.toThrow(
        /tls\.ca, tls\.cert, tls\.key could not be used.*npm install undici/,
      );
      expect(fetch).not.toHaveBeenCalled();
      expect(seen).toEqual([]);
    });

    it("leaves a client without tls as before", async () => {
      breakLibrary();
      await call({ url: httpUrl });
      expect(seen).toEqual([false]);
    });
  });
});
