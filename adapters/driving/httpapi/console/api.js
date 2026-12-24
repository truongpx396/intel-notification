// The operator routes, called with the token the user typed. The page has no other power than that token's.

// The page is served at …/admin/ui/, so the routes are one level up, whatever prefix a proxy adds.
const base = new URL('../', document.baseURI);

export class ApiError extends Error {
  constructor(status, message, row) {
    super(message);
    this.status = status;
    this.row = row; // the row of a list a refusal names
  }
}

// client returns the calls. refused is told when the token is no longer accepted.
export function client(token, refused) {
  async function call(method, path, { query = {}, body } = {}) {
    const url = new URL(path, base);
    for (const [name, value] of Object.entries(query)) {
      if (value !== undefined && value !== null && value !== '' && value !== false) url.searchParams.set(name, value);
    }
    const headers = { authorization: `Bearer ${token}` };
    if (body !== undefined) headers['content-type'] = 'application/json';

    let response;
    try {
      response = await fetch(url, { method, headers, cache: 'no-store', body: body === undefined ? undefined : JSON.stringify(body) });
    } catch {
      throw new ApiError(0, 'Could not reach the service. Check your connection and try again.');
    }
    if (response.status === 401) {
      refused();
      throw new ApiError(401, 'That token was not accepted.');
    }
    let answer;
    try {
      const text = await response.text();
      answer = text ? JSON.parse(text) : undefined;
    } catch {
      answer = undefined;
    }
    if (!response.ok) throw new ApiError(response.status, answer?.error ?? `The service answered ${response.status}.`, answer?.row);
    return answer;
  }

  return {
    get: (path, query) => call('GET', path, { query }),
    post: (path, body) => call('POST', path, { body }),
    put: (path, body) => call('PUT', path, { body }),
  };
}
