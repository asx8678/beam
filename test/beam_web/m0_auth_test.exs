defmodule BeamWeb.M0AuthTest do
  use BeamWeb.ConnCase, async: false

  import ExUnit.CaptureLog

  alias Beam.Auth
  alias Beam.Auth.{LocalSession, UnauthorizedError}
  alias BeamWeb.Plugs.RequireLoopback

  setup do
    original_state_dir = Application.get_env(:beam, :state_dir)

    tmp_state_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_web_auth_#{System.unique_integer([:positive, :monotonic])}"
      )

    Application.put_env(:beam, :state_dir, tmp_state_dir)
    {:ok, _meta} = LocalSession.ensure_initialized(tmp_state_dir)

    on_exit(fn ->
      Application.put_env(:beam, :state_dir, original_state_dir)
      File.rm_rf(tmp_state_dir)
    end)

    %{state_dir: tmp_state_dir}
  end

  describe "loopback isolation and origin checks" do
    test "endpoint binds strictly to 127.0.0.1 and enforces loopback-only check_origin" do
      http_cfg = BeamWeb.Endpoint.config(:http)
      origins = BeamWeb.Endpoint.config(:check_origin)

      assert Keyword.get(http_cfg, :ip) == {127, 0, 0, 1}
      assert is_list(origins)

      assert Enum.all?(
               origins,
               &(String.starts_with?(&1, "http://127.0.0.1:") or
                   String.starts_with?(&1, "http://localhost:"))
             )

      refute Enum.any?(origins, &String.contains?(&1, "0.0.0.0"))

      # Verify forged external origin is rejected (403 halted) by Phoenix WebSocket Transport
      {forged_conn, origin_log} =
        with_log(fn ->
          Phoenix.ConnTest.build_conn(:get, "/live/websocket")
          |> put_req_header("origin", "https://evil.example.com")
          |> Phoenix.Socket.Transport.check_origin(
            Phoenix.LiveView.Socket,
            BeamWeb.Endpoint,
            []
          )
        end)

      assert forged_conn.halted == true
      assert forged_conn.status == 403
      assert origin_log =~ "https://evil.example.com"

      # Verify allowed loopback origin passes check_origin
      allowed_conn =
        Phoenix.ConnTest.build_conn(:get, "/live/websocket")
        |> put_req_header("origin", hd(origins))
        |> Phoenix.Socket.Transport.check_origin(
          Phoenix.LiveView.Socket,
          BeamWeb.Endpoint,
          []
        )

      assert allowed_conn.halted == false
    end

    test "non-loopback remote_ip returns 403 even with forged X-Forwarded-For and Forwarded headers",
         %{
           conn: conn
         } do
      for path <- ["/unlock", "/", "/setup", "/runs/new"] do
        resp_conn =
          conn
          |> Map.put(:remote_ip, {192, 168, 1, 50})
          |> put_req_header("x-forwarded-for", "127.0.0.1")
          |> put_req_header("forwarded", "for=127.0.0.1")
          |> get(path)

        assert resp_conn.status == 403
        assert resp_conn.resp_body =~ "loopback"
      end
    end

    test "RequireLoopback allows both IPv4 127.0.0.1 and IPv6 ::1" do
      assert RequireLoopback.loopback_ip?({127, 0, 0, 1})
      assert RequireLoopback.loopback_ip?({0, 0, 0, 0, 0, 0, 0, 1})
      refute RequireLoopback.loopback_ip?({10, 0, 0, 1})
      refute RequireLoopback.loopback_ip?({0, 0, 0, 0})
    end
  end

  describe "unauthenticated redirects" do
    test "unauthenticated HTTP requests redirect to /unlock", %{conn: conn} do
      for path <- ["/", "/setup", "/runs/new", "/permissions", "/history"] do
        resp = get(conn, path)
        assert redirected_to(resp) == "/unlock"
      end
    end

    test "unauthenticated LiveView mounts redirect to /unlock", %{conn: conn} do
      for path <- ["/setup", "/runs/new", "/permissions", "/history"] do
        assert {:error, {:redirect, %{to: "/unlock"}}} = live(conn, path)
      end
    end
  end

  describe "unlock flow, cookie flags, LiveView on_mount, and token rotation" do
    test "invalid token is rejected with 401 and never echoed", %{conn: conn} do
      conn = post(conn, ~p"/auth/session", %{"token" => "definitely-wrong-secret-token"})

      assert html_response(conn, 401) =~ "Invalid operator token"
      refute html_response(conn, 401) =~ "definitely-wrong-secret-token"
      assert get_session(conn, "token_digest") == nil
    end

    test "non-map session param renders clean 401 instead of 500 BadMapError", %{conn: conn} do
      for bad_params <- [
            %{"session" => "not-a-map"},
            %{"session" => ["unexpected"]},
            %{"token" => "", "session" => "bad"}
          ] do
        resp = post(conn, ~p"/auth/session", bad_params)
        assert html_response(resp, 401) =~ "Invalid operator token"
        assert get_session(resp, "token_digest") == nil
      end
    end

    test "safe_return_path? rejects backslash redirects and login falls back to /", %{
      conn: conn,
      state_dir: dir
    } do
      refute BeamWeb.Auth.safe_return_path?("/\\evil.com")
      refute BeamWeb.Auth.safe_return_path?("//evil.com")
      refute BeamWeb.Auth.safe_return_path?("/setup\\..\\evil")
      assert BeamWeb.Auth.safe_return_path?("/runs/new?project_id=123")

      raw_token = LocalSession.read_operator_token(dir)

      login_conn =
        conn
        |> Phoenix.ConnTest.init_test_session(%{operator_return_to: "/\\evil.com"})
        |> post(~p"/auth/session", %{"token" => raw_token})

      assert redirected_to(login_conn) == "/"
    end

    test "connected LiveView on_mount fails closed when socket peer_data is nil",
         %{state_dir: dir} do
      raw_token = LocalSession.read_operator_token(dir)
      {:ok, operator} = Auth.authenticate_token(raw_token)

      session = %{
        "operator_id" => operator.id,
        "session_id" => operator.session_id,
        "token_digest" => operator.token_digest
      }

      nil_peer_socket = %Phoenix.LiveView.Socket{
        transport_pid: self(),
        private: %{connect_info: %{peer_data: nil}}
      }

      assert {:halt, %Phoenix.LiveView.Socket{redirected: {:redirect, %{to: "/unlock"}}}} =
               BeamWeb.Auth.on_mount(:ensure_authenticated, %{}, session, nil_peer_socket)

      non_loopback_socket = %Phoenix.LiveView.Socket{
        transport_pid: self(),
        private: %{connect_info: %{peer_data: %{address: {192, 168, 1, 50}, port: 54321}}}
      }

      assert {:halt, %Phoenix.LiveView.Socket{redirected: {:redirect, %{to: "/unlock"}}}} =
               BeamWeb.Auth.on_mount(:ensure_authenticated, %{}, session, non_loopback_socket)

      loopback_socket = %Phoenix.LiveView.Socket{
        transport_pid: self(),
        private: %{connect_info: %{peer_data: %{address: {127, 0, 0, 1}, port: 54321}}}
      }

      assert {:cont, %Phoenix.LiveView.Socket{assigns: %{current_operator: %Auth.Operator{}}}} =
               BeamWeb.Auth.on_mount(:ensure_authenticated, %{}, session, loopback_socket)
    end

    test "valid token sets HttpOnly + SameSite=Strict encrypted cookie and passes LiveView on_mount",
         %{
           conn: conn,
           state_dir: dir
         } do
      raw_token = LocalSession.read_operator_token(dir)

      # Submit valid operator.token to POST /auth/session
      login_conn = post(conn, ~p"/auth/session", %{"token" => raw_token})
      assert redirected_to(login_conn) == "/"

      # Verify cookie flags directly and via Set-Cookie header
      session_cookie = login_conn.resp_cookies["_beam_session"]
      assert session_cookie.http_only == true
      assert session_cookie.same_site == "Strict"
      refute String.contains?(session_cookie.value, raw_token)

      set_cookie_headers = get_resp_header(login_conn, "set-cookie")

      assert Enum.any?(set_cookie_headers, fn h ->
               String.contains?(h, "_beam_session=") and
                 String.contains?(h, "HttpOnly") and
                 String.contains?(h, "SameSite=Strict") and
                 not String.contains?(h, raw_token)
             end)

      # Follow authenticated redirect / -> /runs/new
      authed_conn = recycle(login_conn)
      home_conn = get(authed_conn, ~p"/")
      assert redirected_to(home_conn) == "/runs/new"

      # Connected LiveView mounts succeed and render persistent nav & preflight
      {:ok, setup_view, setup_html} = live(recycle(login_conn), ~p"/setup")
      assert setup_html =~ "Projects"
      assert setup_html =~ "preflight-diagnostics-details"
      assert setup_html =~ "127.0.0.1 · Local Lock"
      assert setup_html =~ "Test Permissions"
      refute setup_html =~ raw_token

      # Interactive LiveView event re-authorizes operator cleanly
      html_after = render_click(setup_view, "rerun_preflight")
      assert html_after =~ "Git &amp; Worktrees"

      {:ok, _new_run_view, new_run_html} = live(recycle(login_conn), ~p"/runs/new")
      assert new_run_html =~ "local_owner"
      refute new_run_html =~ raw_token
    end

    test "rotating operator.token immediately invalidates active HTTP and LiveView sessions", %{
      conn: conn,
      state_dir: dir
    } do
      %{conn: authed_conn, operator: operator} = register_and_log_in_operator(%{conn: conn})

      # Works before rotation
      {:ok, _view, html} = live(authed_conn, ~p"/setup")
      assert html =~ "Projects"
      assert html =~ "preflight-diagnostics-details"

      # Rotate operator.token on disk
      {:ok, _} = LocalSession.rotate_token(dir)

      # Previously valid session is now rejected on HTTP and LiveView on_mount
      http_resp = get(authed_conn, ~p"/setup")
      assert redirected_to(http_resp) == "/unlock"

      assert {:error, {:redirect, %{to: "/unlock"}}} = live(authed_conn, ~p"/setup")

      # Server-side authorize! also rejects the stale Operator struct
      assert_raise UnauthorizedError, fn ->
        Auth.authorize!(operator, :run_preflight, :system)
      end
    end

    test "DELETE /auth/session signs out and drops session", %{conn: conn} do
      authed_conn = log_in_operator(conn)
      session = Plug.Conn.get_session(authed_conn)
      {:ok, operator} = Auth.verify_session_digest(session)
      BeamWeb.Endpoint.subscribe(session["live_socket_id"])
      logout_conn = delete(authed_conn, ~p"/auth/session")
      assert_receive %Phoenix.Socket.Broadcast{event: "disconnect"}
      assert {:error, :unauthorized} = Auth.verify_session_digest(session)
      assert {:error, :unauthorized} = Auth.authorize(operator, :run_preflight, :system)
      assert redirected_to(logout_conn) == "/unlock"

      after_logout = get(recycle(logout_conn), ~p"/setup")
      assert redirected_to(after_logout) == "/unlock"
    end
  end

  describe "static asset serving" do
    test "serves built JS and CSS assets over loopback", %{conn: conn} do
      js_conn = get(conn, "/assets/app.js")
      assert js_conn.status == 200
      assert js_conn.resp_body =~ "LiveSocket"
      assert js_conn.resp_body =~ "_scheduleExpiredRetry"
      refute js_conn.resp_body =~ "longPollFallbackMs: 2500"

      css_conn = get(conn, "/assets/app.css")
      assert css_conn.status == 200
      assert byte_size(css_conn.resp_body) > 1_000
    end
  end
end
