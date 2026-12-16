const button = document.querySelector("[data-example]");
const output = document.querySelector("#sample-result");
button.addEventListener("click", async () => {
  button.disabled = true;
  output.textContent = "Reading the public index…";
  try {
    const module =
      button.dataset.example === "matrix"
        ? await import("./matrix.js")
        : await import("./geocode.js");
    const result = await module.example();
    output.textContent = JSON.stringify(result, null, 2);
    if (result.matches !== 0) document.dispatchEvent(new Event("demo-success"));
  } catch (error) {
    output.textContent =
      error.code === "RANGEFIND_ROUTE_NO_PATH"
        ? "No road connects this pair of stops. Try another region or mode."
        : "The public index could not be read. Check its status and try again.";
  } finally {
    button.disabled = false;
  }
});
